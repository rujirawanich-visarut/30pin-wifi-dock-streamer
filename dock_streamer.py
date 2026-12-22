#!/usr/bin/env python3
"""
30-Pin Wi-Fi Dock Streamer — Legacy iOS Audio Bridge (Lumei Sound Deck)
Single-file FastAPI server turning an iPhone 4s (iOS 7.1.2+) and classic 30-pin speaker docks
into a zero-hardware, zero-jailbreak, bit-perfect Wi-Fi audio streamer.

Endpoints:
  - GET  /player              : Strict ES5 + Legacy CSS audio receiver for iOS 7.1.2 Safari
  - GET  /remote              : Modern Responsive Dark UI remote control + Lumei DJ Console
  - GET  /api/state           : Live playback state, queue, telemetry, and server readiness (no-cache)
  - POST /api/command         : Playback, queue, seek, shuffle, and repeat control commands
  - GET  /api/search          : YouTube search (ytsearch8:) or direct URL inspection via yt-dlp
  - GET  /api/library         : Local lossless audio scanner (MUSIC_LIBRARY_DIR)
  - GET  /api/recs/*          : Lumei DJ Console (LLM-Compiled Edge Heuristics + YouTube Innertube)
  - POST /api/save_current    : One-tap save current WAV track to local music library
  - GET  /stream/current.wav  : Finite 16-bit/44.1kHz WAV PCM stream with HTTP 206 Partial Content
  - GET  /stream/current.mp3  : Auto-fallback chunked 320kbps CBR MP3 stream (>600 MB or Live)
  - GET  /stream/silence.wav  : Minimal 100ms silent WAV for iOS 7 Safari audio-gesture unlock
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import math
import os
import platform
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
import wave
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8080"))
BASE_DIR = Path(__file__).resolve().parent
MUSIC_LIBRARY_DIR = Path(os.environ.get("MUSIC_LIBRARY_DIR", os.path.join(os.getcwd(), "music_library")))
TEMP_WAV_DIR = Path(tempfile.gettempdir()) / "lumei_dock_wav_cache"
SILENCE_WAV_PATH = TEMP_WAV_DIR / "silence.wav"
SUPPORTED_AUDIO_EXTENSIONS = {".flac", ".wav", ".m4a", ".mp3"}
STREAM_CHUNK_SIZE = 32768  # 32 KB buffer for subprocess pipes
WAV_BYTES_PER_SEC = 176400  # 16-bit (2 bytes) * 2 channels * 44100 Hz
WAV_SIZE_THRESHOLD_BYTES = 600 * 1_000_000  # 600 MB (~56.7 minutes) -> > 600 MB uses MP3-320 live stream
MP3_BITRATE = "320k"


def _build_silent_wav_bytes(duration_ms: int = 100) -> bytes:
    """Build a valid 16-bit / 44.1kHz stereo PCM silent WAV for iOS 7 audio unlock."""
    buf = io.BytesIO()
    num_frames = int(44100 * (duration_ms / 1000.0))
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(2)
        wf.setsampwidth(2)  # 16-bit PCM
        wf.setframerate(44100)
        wf.writeframes(b"\x00" * (num_frames * 4))
    return buf.getvalue()


SILENT_WAV_BYTES = _build_silent_wav_bytes(100)

NO_CACHE_HEADERS = {
    "Cache-Control": "no-cache, no-store, must-revalidate",
    "Pragma": "no-cache",
    "Expires": "0",
}

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("dock_streamer")


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------
class TrackPayload(BaseModel):
    title: str = Field(..., min_length=1, max_length=300)
    artist: str = Field(default="Unknown Artist", max_length=200)
    source: str = Field(..., pattern="^(youtube|local)$")
    target: str = Field(..., min_length=1, max_length=1000)
    duration: str = Field(default="", max_length=32)


class CommandRequest(BaseModel):
    action: str = Field(..., min_length=1, max_length=40)
    track: Optional[TrackPayload] = None
    index: Optional[int] = None
    to_index: Optional[int] = None
    track_version_id: Optional[int] = None
    version: Optional[int] = None
    position: Optional[float] = None


class VibeRequest(BaseModel):
    prompt: str = Field(default="", max_length=300)


# ---------------------------------------------------------------------------
# Process Tree Utilities (Zombie-Free Cleanup)
# ---------------------------------------------------------------------------
def kill_process_tree(proc: Optional[subprocess.Popen]) -> None:
    """Terminate a subprocess and its entire child process tree cleanly."""
    if proc is None:
        return
    pid = proc.pid
    if proc.poll() is not None:
        # Process already exited; reap it just in case
        try:
            proc.wait(timeout=0.5)
        except subprocess.TimeoutExpired:
            pass
        return

    try:
        if platform.system() == "Windows":
            # /F = force, /T = terminate child process tree, /PID = target
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
                check=False,
            )
        else:
            try:
                pgid = os.getpgid(pid)
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except PermissionError:
                proc.kill()
    except (OSError, subprocess.SubprocessError) as exc:
        logger.warning("Process tree termination warning for PID %s: %s", pid, exc)
        try:
            proc.kill()
        except OSError:
            pass

    try:
        proc.wait(timeout=2)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=1)
        except (OSError, subprocess.TimeoutExpired):
            pass


def _popen_group_kwargs() -> Dict[str, Any]:
    """Return platform-specific Popen kwargs so each pipeline owns a killable group."""
    if platform.system() == "Windows":
        creationflags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        creationflags |= getattr(subprocess, "CREATE_NO_WINDOW", 0)
        return {"creationflags": creationflags}
    return {"start_new_session": True}


def resolve_local_audio_path(relative_target: str) -> Path:
    """Safely resolve a local file path inside MUSIC_LIBRARY_DIR (prevents traversal)."""
    library_root = MUSIC_LIBRARY_DIR.resolve()
    candidate = (library_root / relative_target).resolve()
    try:
        candidate.relative_to(library_root)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid local file path.") from exc

    if not candidate.is_file():
        raise HTTPException(status_code=404, detail="Local audio file not found.")

    if candidate.suffix.lower() not in SUPPORTED_AUDIO_EXTENSIONS:
        raise HTTPException(status_code=400, detail="Unsupported audio format.")

    return candidate


def validate_youtube_url(url: str) -> str:
    """Ensure the YouTube target is a safe HTTP(S) URL."""
    cleaned = url.strip()
    if not (cleaned.startswith("http://") or cleaned.startswith("https://")):
        raise HTTPException(status_code=400, detail="Invalid YouTube URL.")
    return cleaned


def format_duration(seconds: Any) -> str:
    """Format seconds into MM:SS or HH:MM:SS."""
    if seconds is None:
        return "--:--"
    try:
        total = int(float(seconds))
    except (TypeError, ValueError):
        return "--:--"
    if total < 0:
        return "--:--"
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


# ---------------------------------------------------------------------------
# Auto-Fallback Hybrid Probing, WAV Double-Buffer & Live MP3-320 Engine
# ---------------------------------------------------------------------------
def _safe_unlink(path: Optional[Path]) -> None:
    if path is None:
        return
    try:
        if path.exists():
            path.unlink()
    except OSError:
        pass


def _cleanup_old_wav_files(keep_paths: Optional[set] = None) -> None:
    """Keep at most 2 temp audio files (current + next) plus silence.wav."""
    if not TEMP_WAV_DIR.exists():
        return
    keep_resolved = {p.resolve() for p in (keep_paths or set()) if p is not None}
    for pattern in ("current_*.wav*", "next_*.wav*", "track_*.wav*", "raw_*"):
        for entry in TEMP_WAV_DIR.glob(pattern):
            try:
                if entry.resolve() in keep_resolved:
                    continue
            except OSError:
                pass
            _safe_unlink(entry)


def _yt_dlp_base_args(yt_dlp_bin: str) -> List[str]:
    """Build yt-dlp base command including Node.js runtime if available (required by yt-dlp 2026+)."""
    cmd = [yt_dlp_bin]
    if shutil.which("node"):
        cmd.extend(["--js-runtimes", "node"])
    return cmd


def parse_duration_seconds(duration_text: str) -> Optional[float]:
    """Parse MM:SS or HH:MM:SS into seconds; return None if not a valid timestamp."""
    if not duration_text:
        return None
    cleaned = duration_text.strip()
    if re.match(r"^\d+:\d{2}$", cleaned):
        mins, secs = cleaned.split(":")
        return float(int(mins) * 60 + int(secs))
    if re.match(r"^\d+:\d{2}:\d{2}$", cleaned):
        hrs, mins, secs = cleaned.split(":")
        return float(int(hrs) * 3600 + int(mins) * 60 + int(secs))
    return None


def probe_track_stream_mode(track: Dict[str, Any]) -> Dict[str, Any]:
    """
    Decide between 'WAV' (<= 600 MB) and 'MP3-320' (> 600 MB or Live Stream).
    Uses estimated_wav_bytes = duration_sec * 176400 (16-bit / 44.1kHz Stereo).
    """
    source = track.get("source", "")
    target = track.get("target", "")
    dur_str = (track.get("duration") or "").strip()

    if "live" in dur_str.lower() and not re.search(r"\d+:\d{2}", dur_str):
        return {"stream_mode": "MP3-320", "duration_sec": None, "is_live": True, "estimated_wav_bytes": None}

    duration_sec = parse_duration_seconds(dur_str)
    is_live = False

    if source == "local":
        audio_path = resolve_local_audio_path(target)
        ffprobe_bin = shutil.which("ffprobe")
        if ffprobe_bin:
            try:
                proc = subprocess.run(
                    [
                        ffprobe_bin,
                        "-v",
                        "error",
                        "-show_entries",
                        "format=duration",
                        "-of",
                        "default=noprint_wrappers=1:nokey=1",
                        str(audio_path),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=5,
                    check=False,
                    **_popen_group_kwargs(),
                )
                val = proc.stdout.strip()
                if val:
                    duration_sec = float(val)
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                logger.warning("ffprobe duration check skipped for %s: %s", audio_path.name, exc)

        if duration_sec is not None:
            est_bytes = int(duration_sec * WAV_BYTES_PER_SEC)
            mode = "MP3-320" if est_bytes > WAV_SIZE_THRESHOLD_BYTES else "WAV"
            return {"stream_mode": mode, "duration_sec": duration_sec, "is_live": False, "estimated_wav_bytes": est_bytes}
        return {"stream_mode": "WAV", "duration_sec": None, "is_live": False, "estimated_wav_bytes": None}

    if source == "youtube":
        if duration_sec is None:
            yt_dlp_bin = shutil.which("yt-dlp")
            if yt_dlp_bin:
                try:
                    safe_url = validate_youtube_url(target)
                    proc = subprocess.run(
                        _yt_dlp_base_args(yt_dlp_bin)
                        + [
                            "--print",
                            "%(is_live)s|%(duration)s",
                            "--no-playlist",
                            "--no-warnings",
                            "--skip-download",
                            "--",
                            safe_url,
                        ],
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        timeout=12,
                        check=False,
                        **_popen_group_kwargs(),
                    )
                    line = (proc.stdout or "").strip().splitlines()
                    if line:
                        parts = line[0].split("|", 1)
                        live_flag = parts[0].strip().lower()
                        dur_val = parts[1].strip() if len(parts) > 1 else ""
                        if live_flag == "true":
                            is_live = True
                        if dur_val and dur_val.upper() != "NA" and dur_val.lower() != "none":
                            try:
                                duration_sec = float(dur_val)
                            except ValueError:
                                duration_sec = None
                except (OSError, subprocess.SubprocessError, HTTPException) as exc:
                    logger.warning("yt-dlp metadata probe warning for %s: %s", target, exc)

        if is_live or duration_sec is None:
            return {"stream_mode": "MP3-320", "duration_sec": duration_sec, "is_live": True, "estimated_wav_bytes": None}

        est_bytes = int(duration_sec * WAV_BYTES_PER_SEC)
        mode = "MP3-320" if est_bytes > WAV_SIZE_THRESHOLD_BYTES else "WAV"
        return {"stream_mode": mode, "duration_sec": duration_sec, "is_live": False, "estimated_wav_bytes": est_bytes}

    return {"stream_mode": "WAV", "duration_sec": duration_sec, "is_live": False, "estimated_wav_bytes": None}


class LiveMp3Pipeline:
    """Real-time chunked 320kbps CBR MP3 stream pipeline for >600MB tracks & live streams."""

    def __init__(self, session_id: str, track: Dict[str, Any]) -> None:
        self.session_id = session_id
        self.track = track
        self.yt_proc: Optional[subprocess.Popen] = None
        self.ffmpeg_proc: Optional[subprocess.Popen] = None
        self._closed = False
        self._lock = threading.Lock()

    def start(self) -> None:
        ffmpeg_bin = shutil.which("ffmpeg")
        if not ffmpeg_bin:
            raise RuntimeError("ffmpeg is not installed or not in PATH.")

        popen_extra = _popen_group_kwargs()
        source = self.track["source"]
        target = self.track["target"]

        if source == "local":
            audio_path = resolve_local_audio_path(target)
            ffmpeg_cmd = [
                ffmpeg_bin,
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                str(audio_path),
                "-vn",
                "-f",
                "mp3",
                "-acodec",
                "libmp3lame",
                "-b:a",
                MP3_BITRATE,
                "-ar",
                "44100",
                "-ac",
                "2",
                "-fflags",
                "nobuffer",
                "-flush_packets",
                "1",
                "pipe:1",
            ]
            self.ffmpeg_proc = subprocess.Popen(
                ffmpeg_cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                bufsize=STREAM_CHUNK_SIZE,
                **popen_extra,
            )
            logger.info("Streaming Live MP3-320 (local): %s (PID %s)", audio_path.name, self.ffmpeg_proc.pid)

        elif source == "youtube":
            yt_dlp_bin = shutil.which("yt-dlp")
            if not yt_dlp_bin:
                raise RuntimeError("yt-dlp is not installed or not in PATH.")
            safe_url = validate_youtube_url(target)

            yt_cmd = _yt_dlp_base_args(yt_dlp_bin) + [
                "-f",
                "bestaudio/best",
                "--no-playlist",
                "--no-part",
                "--quiet",
                "--no-warnings",
                "-o",
                "-",
                "--",
                safe_url,
            ]
            self.yt_proc = subprocess.Popen(
                yt_cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                bufsize=STREAM_CHUNK_SIZE,
                **popen_extra,
            )
            ffmpeg_cmd = [
                ffmpeg_bin,
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                "pipe:0",
                "-vn",
                "-f",
                "mp3",
                "-acodec",
                "libmp3lame",
                "-b:a",
                MP3_BITRATE,
                "-ar",
                "44100",
                "-ac",
                "2",
                "-fflags",
                "nobuffer",
                "-flush_packets",
                "1",
                "pipe:1",
            ]
            self.ffmpeg_proc = subprocess.Popen(
                ffmpeg_cmd,
                stdin=self.yt_proc.stdout,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                bufsize=STREAM_CHUNK_SIZE,
                **popen_extra,
            )
            if self.yt_proc.stdout is not None:
                self.yt_proc.stdout.close()
            logger.info(
                "Streaming Live MP3-320 (YouTube): %s (yt-dlp PID %s -> ffmpeg PID %s)",
                self.track["title"],
                self.yt_proc.pid,
                self.ffmpeg_proc.pid,
            )
        else:
            raise ValueError(f"Unsupported track source: {source}")

    def read_chunk(self) -> bytes:
        if self._closed or self.ffmpeg_proc is None or self.ffmpeg_proc.stdout is None:
            return b""
        try:
            return self.ffmpeg_proc.stdout.read(STREAM_CHUNK_SIZE)
        except (OSError, ValueError):
            return b""

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            ffmpeg_proc = self.ffmpeg_proc
            yt_proc = self.yt_proc
            self.ffmpeg_proc = None
            self.yt_proc = None
        if ffmpeg_proc is not None and ffmpeg_proc.stdout is not None:
            try:
                ffmpeg_proc.stdout.close()
            except OSError:
                pass
        kill_process_tree(ffmpeg_proc)
        kill_process_tree(yt_proc)


class WavRenderJob:
    """Renders a track (local or YouTube) into a finite 16-bit/44.1kHz WAV file cleanly."""

    def __init__(self, job_id: int, track: Dict[str, Any], output_path: Path, role: str = "current") -> None:
        self.job_id = job_id
        self.track = track
        self.output_path = output_path
        self.role = role
        self.part_path = output_path.with_suffix(".part.wav")
        self.raw_prefix = f"raw_{role}_{job_id}_{uuid.uuid4().hex[:6]}"
        self.yt_proc: Optional[subprocess.Popen] = None
        self.ffmpeg_proc: Optional[subprocess.Popen] = None
        self._cancelled = False
        self._lock = threading.Lock()

    def _cleanup_raw_files(self) -> None:
        if not TEMP_WAV_DIR.exists():
            return
        for raw_file in TEMP_WAV_DIR.glob(f"{self.raw_prefix}*"):
            _safe_unlink(raw_file)

    def is_cancelled(self) -> bool:
        with self._lock:
            return self._cancelled

    def cancel(self) -> None:
        with self._lock:
            if self._cancelled:
                return
            self._cancelled = True
            ffmpeg_proc = self.ffmpeg_proc
            yt_proc = self.yt_proc
            self.ffmpeg_proc = None
            self.yt_proc = None
        kill_process_tree(ffmpeg_proc)
        kill_process_tree(yt_proc)
        _safe_unlink(self.part_path)
        self._cleanup_raw_files()

    def run(self) -> Path:
        ffmpeg_bin = shutil.which("ffmpeg")
        if not ffmpeg_bin:
            raise RuntimeError("ffmpeg is not installed or not in PATH.")

        TEMP_WAV_DIR.mkdir(parents=True, exist_ok=True)
        popen_extra = _popen_group_kwargs()
        source = self.track["source"]
        target = self.track["target"]
        t0 = time.time()

        try:
            if source == "local":
                audio_path = resolve_local_audio_path(target)
                ffmpeg_cmd = [
                    ffmpeg_bin,
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    str(audio_path),
                    "-vn",
                    "-f",
                    "wav",
                    "-acodec",
                    "pcm_s16le",
                    "-ar",
                    "44100",
                    "-ac",
                    "2",
                    str(self.part_path),
                ]
                proc = subprocess.Popen(
                    ffmpeg_cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    **popen_extra,
                )
                with self._lock:
                    if self._cancelled:
                        kill_process_tree(proc)
                        raise RuntimeError("Render cancelled.")
                    self.ffmpeg_proc = proc

                logger.info("[%s] Rendering local WAV (16/44.1): %s (PID %s)", self.role, audio_path.name, proc.pid)
                _, stderr_bytes = proc.communicate()
                if self.is_cancelled():
                    raise RuntimeError("Render cancelled.")
                if proc.returncode != 0:
                    err_msg = (stderr_bytes or b"").decode("utf-8", "replace").strip()
                    raise RuntimeError(f"ffmpeg failed ({proc.returncode}): {err_msg}")

            elif source == "youtube":
                yt_dlp_bin = shutil.which("yt-dlp")
                if not yt_dlp_bin:
                    raise RuntimeError("yt-dlp is not installed or not in PATH.")
                safe_url = validate_youtube_url(target)

                # Step 1: Download raw audio to seekable temp file (immune to pipe:0 M4A/HLS corruption)
                raw_tpl = str(TEMP_WAV_DIR / f"{self.raw_prefix}.%(ext)s")
                yt_cmd = _yt_dlp_base_args(yt_dlp_bin) + [
                    "-f",
                    "bestaudio/best",
                    "--no-playlist",
                    "--no-part",
                    "--retries",
                    "3",
                    "--fragment-retries",
                    "3",
                    "--no-warnings",
                    "-o",
                    raw_tpl,
                    "--",
                    safe_url,
                ]
                yt_proc = subprocess.Popen(
                    yt_cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    **popen_extra,
                )
                with self._lock:
                    if self._cancelled:
                        kill_process_tree(yt_proc)
                        raise RuntimeError("Render cancelled.")
                    self.yt_proc = yt_proc

                logger.info(
                    "[%s] Downloading YouTube audio: %s (yt-dlp PID %s)",
                    self.role,
                    self.track["title"],
                    yt_proc.pid,
                )
                _, yt_err = yt_proc.communicate()
                if self.is_cancelled():
                    raise RuntimeError("Render cancelled.")
                if yt_proc.returncode != 0:
                    err_msg = (yt_err or b"").decode("utf-8", "replace").strip()
                    raise RuntimeError(f"yt-dlp download failed ({yt_proc.returncode}): {err_msg[-300:]}")

                raw_candidates = [
                    p for p in TEMP_WAV_DIR.glob(f"{self.raw_prefix}.*")
                    if p.is_file() and p.stat().st_size > 0
                ]
                if not raw_candidates:
                    raise RuntimeError("yt-dlp finished but produced no audio file.")
                raw_audio_path = raw_candidates[0]

                # Step 2: Convert seekable local audio file to bit-perfect 16-bit/44.1kHz WAV
                ffmpeg_cmd = [
                    ffmpeg_bin,
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    str(raw_audio_path),
                    "-vn",
                    "-f",
                    "wav",
                    "-acodec",
                    "pcm_s16le",
                    "-ar",
                    "44100",
                    "-ac",
                    "2",
                    str(self.part_path),
                ]
                ff_proc = subprocess.Popen(
                    ffmpeg_cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    **popen_extra,
                )
                with self._lock:
                    if self._cancelled:
                        kill_process_tree(ff_proc)
                        raise RuntimeError("Render cancelled.")
                    self.ffmpeg_proc = ff_proc

                _, ff_err = ff_proc.communicate()
                if self.is_cancelled():
                    raise RuntimeError("Render cancelled.")
                if ff_proc.returncode != 0:
                    err_msg = (ff_err or b"").decode("utf-8", "replace").strip()
                    raise RuntimeError(f"ffmpeg WAV convert failed ({ff_proc.returncode}): {err_msg[-300:]}")
            else:
                raise ValueError(f"Unsupported track source: {source}")

            if not self.part_path.is_file() or self.part_path.stat().st_size <= 44:
                raise RuntimeError("Rendered WAV file is empty or incomplete.")

            os.replace(self.part_path, self.output_path)
            size_mb = self.output_path.stat().st_size / (1024 * 1024)
            logger.info(
                "[%s] WAV ready: %s (%.2f MB in %.2fs)",
                self.role,
                self.track["title"],
                size_mb,
                time.time() - t0,
            )
            return self.output_path
        finally:
            with self._lock:
                ff_p = self.ffmpeg_proc
                yt_p = self.yt_proc
                self.ffmpeg_proc = None
                self.yt_proc = None
            kill_process_tree(ff_p)
            kill_process_tree(yt_p)
            self._cleanup_raw_files()
            if self.is_cancelled():
                _safe_unlink(self.part_path)
                _safe_unlink(self.output_path)


class DockStateManager:
    """Thread-safe Hybrid Streamer (WAV <=600MB / MP3-320 >600MB) + Double-Buffer Queue Manager."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.current_track: Optional[Dict[str, Any]] = None
        self.status: str = "idle"  # "idle" | "buffering" | "playing" | "paused" | "error"
        self.stream_mode: str = "WAV"  # "WAV" | "MP3-320"
        self.stream_url: str = ""  # "/stream/current.wav" | "/stream/current.mp3" | ""
        self.last_error: str = ""
        self.queue: List[Dict[str, Any]] = []
        self.repeat_one: bool = False
        self.track_version_id: int = 0
        self.current_time: float = 0.0
        self.duration: float = 0.0
        self.seek_target: Optional[float] = None
        self.seek_id: int = 0
        self.updated_at: float = time.time()
        self._ffmpeg_ok: bool = bool(shutil.which("ffmpeg"))
        self._yt_dlp_ok: bool = bool(shutil.which("yt-dlp"))
        self._node_ok: bool = bool(shutil.which("node"))

        # Current track workers / buffers
        self._render_seq: int = 0
        self._active_job: Optional[WavRenderJob] = None
        self._ready_wav_path: Optional[Path] = None
        self._live_mp3_pipeline: Optional[LiveMp3Pipeline] = None

        # Next track double-buffer pre-render state
        self._next_seq: int = 0
        self._next_job: Optional[WavRenderJob] = None
        self._next_track_id: Optional[str] = None
        self._next_wav_path: Optional[Path] = None
        self._next_status: str = "idle"  # "idle" | "buffering" | "ready" | "mp3_live"

        # Layer 3: Server-Side WAV Precision Duration Watchdog (pause-aware)
        self._track_duration_sec: float = 0.0
        self._playback_started_at: Optional[float] = None
        self._stream_first_fetched: bool = False
        self._paused_at: Optional[float] = None
        self._paused_total_sec: float = 0.0
        self._watchdog_stop = threading.Event()
        self._watchdog_thread: Optional[threading.Thread] = None

    def get_state(self) -> Dict[str, Any]:
        with self._lock:
            head_id = self.queue[0]["id"] if self.queue else None
            next_ready = bool(
                head_id is not None
                and self._next_track_id == head_id
                and self._next_status == "ready"
                and self._next_wav_path is not None
                and self._next_wav_path.is_file()
            )
            next_status = self._next_status if (head_id is not None and self._next_track_id == head_id) else "idle"
            return {
                "current_track": self.current_track,
                "status": self.status,
                "is_playing": self.status == "playing",
                "stream_mode": self.stream_mode if self.current_track else "",
                "stream_url": self.stream_url if (self.current_track and self.status in ("playing", "paused")) else "",
                "next_ready": next_ready,
                "next_status": next_status,
                "repeat_one": self.repeat_one,
                "last_error": self.last_error,
                "queue": list(self.queue),
                "queue_length": len(self.queue),
                "track_version_id": self.track_version_id,
                "current_time": round(self.current_time, 2),
                "duration": round(self.duration, 2),
                "seek_target": round(self.seek_target, 2) if self.seek_target is not None else None,
                "seek_id": self.seek_id,
                "server_ready": bool(self._ffmpeg_ok and self._yt_dlp_ok),
                "ffmpeg_ok": self._ffmpeg_ok,
                "yt_dlp_ok": self._yt_dlp_ok,
                "node_ok": self._node_ok,
                "updated_at": int(self.updated_at * 1000),
            }

    def get_ready_wav_path(self) -> Optional[Path]:
        with self._lock:
            if self._ready_wav_path is not None and self._ready_wav_path.is_file():
                return self._ready_wav_path
            return None

    def _reset_playback_timer_locked(self, wav_path: Optional[Path] = None) -> None:
        self._paused_at = None
        self._paused_total_sec = 0.0
        self._stream_first_fetched = False
        self.current_time = 0.0
        self.seek_target = None
        if wav_path is not None and wav_path.is_file():
            try:
                size_bytes = wav_path.stat().st_size
                self._track_duration_sec = max(0.0, (size_bytes - 44) / float(WAV_BYTES_PER_SEC))
            except OSError:
                self._track_duration_sec = 0.0
            self.duration = self._track_duration_sec
            self._playback_started_at = time.time()
        else:
            self._track_duration_sec = 0.0
            self.duration = 0.0
            self._playback_started_at = None

    def update_player_telemetry(
        self,
        pos: Optional[float] = None,
        dur: Optional[float] = None,
        ver: Optional[int] = None,
    ) -> None:
        """Update playback current_time & duration from /player polling query params."""
        with self._lock:
            if ver is not None and ver != self.track_version_id:
                return
            if self.status not in ("playing", "paused"):
                return
            if dur is not None and math.isfinite(dur) and dur > 0:
                self.duration = dur
            if pos is not None and math.isfinite(pos) and pos >= 0:
                if self.duration > 0:
                    pos = min(pos, self.duration)
                self.current_time = pos

    def seek(self, position: Optional[float]) -> Dict[str, Any]:
        """Seek playback position in WAV mode and resync Layer-3 WAV Watchdog."""
        if position is None or not math.isfinite(position) or position < 0:
            raise HTTPException(status_code=400, detail="Invalid seek position.")
        with self._lock:
            if self.current_track is None or self.status not in ("playing", "paused"):
                raise HTTPException(status_code=400, detail="No active track to seek.")
            if self.stream_mode != "WAV":
                raise HTTPException(status_code=400, detail="Seeking is only available in WAV 16/44.1 mode.")

            target = float(position)
            max_dur = self.duration if self.duration > 0 else self._track_duration_sec
            if max_dur > 0.5:
                target = min(target, max_dur - 0.5)
            target = max(0.0, target)

            self.seek_target = target
            self.seek_id += 1
            self.current_time = target

            # Resync Layer-3 Server WAV Watchdog so backward/forward seek never misfires
            now = time.time()
            self._playback_started_at = now - target
            self._paused_total_sec = 0.0
            self._stream_first_fetched = True
            if self.status == "paused":
                self._paused_at = now
            else:
                self._paused_at = None

            self.updated_at = now
            logger.info("Seek requested -> %.1fs (seek_id=%s, track=%s)", target, self.seek_id, self.current_track["title"])
            return self.get_state()

    def mark_wav_stream_fetched(self) -> None:
        """Snap server watchdog start time to the exact moment iPhone 4s begins fetching WAV."""
        with self._lock:
            if self.status == "playing" and self.stream_mode == "WAV" and not self._stream_first_fetched:
                self._stream_first_fetched = True
                self._playback_started_at = time.time()
                self._paused_total_sec = 0.0

    def start_watchdog(self) -> None:
        if self._watchdog_thread is not None and self._watchdog_thread.is_alive():
            return
        self._watchdog_stop.clear()
        self._watchdog_thread = threading.Thread(target=self._watchdog_loop, daemon=True)
        self._watchdog_thread.start()

    def _watchdog_loop(self) -> None:
        while not self._watchdog_stop.wait(1.0):
            trigger_ver: Optional[int] = None
            elapsed_val = 0.0
            dur_val = 0.0
            with self._lock:
                if (
                    self.status == "playing"
                    and self.stream_mode == "WAV"
                    and self._track_duration_sec > 1.0
                    and self._playback_started_at is not None
                ):
                    elapsed_val = (time.time() - self._playback_started_at) - self._paused_total_sec
                    dur_val = self._track_duration_sec
                    # 3.0s grace window so iPhone 4s Layers 1 & 2 get first crack at 0.0s–1.5s
                    if elapsed_val >= dur_val + 3.0:
                        trigger_ver = self.track_version_id
            if trigger_ver is not None:
                logger.info(
                    "Layer-3 Server WAV Watchdog auto-advancing (ver=%s, elapsed=%.1fs / dur=%.1fs)",
                    trigger_ver,
                    elapsed_val,
                    dur_val,
                )
                self.handle_track_ended(trigger_ver)

    def _keep_wav_set(self) -> set:
        keep = set()
        if self._ready_wav_path is not None:
            keep.add(self._ready_wav_path)
        if self._next_wav_path is not None:
            keep.add(self._next_wav_path)
        return keep

    def _make_track_dict(self, payload: TrackPayload) -> Dict[str, Any]:
        if payload.source == "local":
            resolve_local_audio_path(payload.target)
        else:
            validate_youtube_url(payload.target)
        return {
            "id": uuid.uuid4().hex[:10],
            "title": payload.title.strip(),
            "artist": payload.artist.strip() or ("YouTube" if payload.source == "youtube" else "Local Lossless"),
            "source": payload.source,
            "target": payload.target.strip(),
            "duration": payload.duration.strip(),
        }

    def kill_live_mp3(self) -> None:
        with self._lock:
            pipe = self._live_mp3_pipeline
            self._live_mp3_pipeline = None
        if pipe is not None:
            pipe.close()

    def register_mp3_pipeline(self, pipeline: LiveMp3Pipeline) -> None:
        with self._lock:
            old_pipe = self._live_mp3_pipeline
            self._live_mp3_pipeline = pipeline
        if old_pipe is not None and old_pipe.session_id != pipeline.session_id:
            old_pipe.close()

    def release_mp3_pipeline(self, pipeline: LiveMp3Pipeline) -> None:
        with self._lock:
            if self._live_mp3_pipeline is pipeline:
                self._live_mp3_pipeline = None
        pipeline.close()

    def cancel_next_prebuffer(self) -> None:
        with self._lock:
            self._next_seq += 1
            job = self._next_job
            old_next_path = self._next_wav_path
            self._next_job = None
            self._next_track_id = None
            self._next_wav_path = None
            self._next_status = "idle"
        if job is not None:
            job.cancel()
        _safe_unlink(old_next_path)

    def kill_active_stream(self) -> None:
        with self._lock:
            job = self._active_job
            self._active_job = None
        if job is not None:
            job.cancel()
        self.kill_live_mp3()

    def shutdown_all(self) -> None:
        self._watchdog_stop.set()
        self.kill_active_stream()
        self.cancel_next_prebuffer()
        _cleanup_old_wav_files(keep_paths=None)

    def _sync_next_prebuffer(self) -> None:
        """Ensure background pre-buffering matches queue[0] when current track is playing."""
        with self._lock:
            if not self.queue or self.status not in ("playing", "paused"):
                need_cancel = (
                    self._next_job is not None
                    or self._next_wav_path is not None
                    or self._next_track_id is not None
                )
                if need_cancel:
                    self.cancel_next_prebuffer()
                return

            head = self.queue[0]
            if self._next_track_id == head["id"] and self._next_status in ("buffering", "ready", "mp3_live"):
                return

            self.cancel_next_prebuffer()
            self._next_seq += 1
            seq = self._next_seq
            self._next_track_id = head["id"]
            self._next_status = "buffering"
            self.updated_at = time.time()

        threading.Thread(target=self._prebuffer_next_worker, args=(seq, head), daemon=True).start()

    def _prebuffer_next_worker(self, seq: int, track: Dict[str, Any]) -> None:
        probe = probe_track_stream_mode(track)
        with self._lock:
            if self._next_seq != seq or not self.queue or self.queue[0]["id"] != track["id"]:
                return

        if probe["stream_mode"] == "MP3-320":
            logger.info("[next] Skipping disk pre-buffer (MP3-320 live stream): %s", track["title"])
            with self._lock:
                if self._next_seq == seq and self.queue and self.queue[0]["id"] == track["id"]:
                    self._next_status = "mp3_live"
                    self.updated_at = time.time()
            return

        out_path = TEMP_WAV_DIR / f"next_{track['id']}_{seq}.wav"
        job = WavRenderJob(job_id=seq, track=track, output_path=out_path, role="next")
        with self._lock:
            if self._next_seq != seq or not self.queue or self.queue[0]["id"] != track["id"]:
                return
            self._next_job = job

        try:
            ready_path = job.run()
        except Exception as exc:
            if job.is_cancelled():
                return
            logger.warning("[next] Pre-buffer WAV failed for '%s': %s", track["title"], exc)
            with self._lock:
                if self._next_seq == seq:
                    self._next_job = None
                    self._next_status = "idle"
                    self._next_track_id = None
                    self.updated_at = time.time()
            return

        with self._lock:
            if job.is_cancelled() or self._next_seq != seq or not self.queue or self.queue[0]["id"] != track["id"]:
                _safe_unlink(ready_path)
                return
            self._next_job = None
            self._next_wav_path = ready_path
            self._next_status = "ready"
            self.updated_at = time.time()
            keep = self._keep_wav_set()

        _cleanup_old_wav_files(keep_paths=keep)

    def _activate_track(self, track: Dict[str, Any]) -> None:
        """Start playing a track — promoting pre-buffered next_<id>.wav in 0 seconds if ready!"""
        promoted_path: Optional[Path] = None
        with self._lock:
            if (
                self._next_track_id == track["id"]
                and self._next_status == "ready"
                and self._next_wav_path is not None
                and self._next_wav_path.is_file()
            ):
                src_next = self._next_wav_path
                self._next_seq += 1
                self._next_job = None
                self._next_track_id = None
                self._next_wav_path = None
                self._next_status = "idle"
                self._render_seq += 1
                seq = self._render_seq
                target_current = TEMP_WAV_DIR / f"current_{track['id']}_{seq}.wav"
                try:
                    os.replace(src_next, target_current)
                    promoted_path = target_current
                except OSError:
                    promoted_path = src_next

        if promoted_path is not None:
            self.kill_active_stream()
            with self._lock:
                self.current_track = track
                self.stream_mode = "WAV"
                self.stream_url = "/stream/current.wav"
                self._ready_wav_path = promoted_path
                self.status = "playing"
                self.last_error = ""
                self.track_version_id += 1
                self._reset_playback_timer_locked(promoted_path)
                self.updated_at = time.time()
                keep = self._keep_wav_set()
            logger.info("0-Second Promotion from Pre-buffer: %s -> %s", track["title"], promoted_path.name)
            _cleanup_old_wav_files(keep_paths=keep)
            self._sync_next_prebuffer()
            return

        with self._lock:
            if self._next_track_id == track["id"]:
                self.cancel_next_prebuffer()

        self.kill_active_stream()
        with self._lock:
            self._render_seq += 1
            seq = self._render_seq
            self.current_track = track
            self.status = "buffering"
            self.stream_mode = "WAV"
            self.stream_url = ""
            self.last_error = ""
            self._ready_wav_path = None
            self._reset_playback_timer_locked(None)
            self.updated_at = time.time()

        threading.Thread(target=self._prepare_current_worker, args=(seq, track), daemon=True).start()

    def _prepare_current_worker(self, seq: int, track: Dict[str, Any]) -> None:
        probe = probe_track_stream_mode(track)
        with self._lock:
            if self._render_seq != seq:
                return

        if probe["stream_mode"] == "MP3-320":
            est_mb = round((probe["estimated_wav_bytes"] or 0) / (1024 * 1024), 1)
            logger.info(
                "Auto-Fallback -> MP3-320 Live Stream: %s (live=%s, est_wav=%.1f MB)",
                track["title"],
                probe["is_live"],
                est_mb,
            )
            with self._lock:
                if self._render_seq != seq:
                    return
                self.stream_mode = "MP3-320"
                self.stream_url = "/stream/current.mp3"
                self._ready_wav_path = None
                self._reset_playback_timer_locked(None)
                self.status = "playing"
                self.last_error = ""
                self.track_version_id += 1
                self.updated_at = time.time()
                keep = self._keep_wav_set()
            _cleanup_old_wav_files(keep_paths=keep)
            self._sync_next_prebuffer()
            return

        out_path = TEMP_WAV_DIR / f"current_{track['id']}_{seq}.wav"
        job = WavRenderJob(job_id=seq, track=track, output_path=out_path, role="current")
        with self._lock:
            if self._render_seq != seq:
                return
            self._active_job = job

        try:
            ready_path = job.run()
        except Exception as exc:
            if job.is_cancelled():
                return
            logger.error("Failed to render WAV for '%s': %s", track["title"], exc)
            with self._lock:
                if self._render_seq == seq:
                    self.status = "error"
                    self.stream_url = ""
                    self.last_error = "Unable to decode audio track."
                    self._active_job = None
                    self.updated_at = time.time()
            return

        with self._lock:
            if job.is_cancelled() or self._render_seq != seq:
                _safe_unlink(ready_path)
                return
            self._ready_wav_path = ready_path
            self._active_job = None
            self.stream_mode = "WAV"
            self.stream_url = "/stream/current.wav"
            self.status = "playing"
            self.last_error = ""
            self.track_version_id += 1
            self._reset_playback_timer_locked(ready_path)
            self.updated_at = time.time()
            keep = self._keep_wav_set()

        _cleanup_old_wav_files(keep_paths=keep)
        self._sync_next_prebuffer()

    def play_now(self, payload: TrackPayload) -> Dict[str, Any]:
        track = self._make_track_dict(payload)
        self.cancel_next_prebuffer()
        self._activate_track(track)
        return self.get_state()

    def add_queue(self, payload: TrackPayload) -> Dict[str, Any]:
        track = self._make_track_dict(payload)
        start_now = False
        with self._lock:
            if self.current_track is None and self.status in ("idle", "error"):
                start_now = True
            else:
                self.queue.append(track)
                self.updated_at = time.time()
        if start_now:
            self._activate_track(track)
        else:
            self._sync_next_prebuffer()
        return self.get_state()

    def skip_next(self) -> Dict[str, Any]:
        next_track: Optional[Dict[str, Any]] = None
        with self._lock:
            if self.queue:
                next_track = self.queue.pop(0)
            else:
                self.kill_active_stream()
                self.cancel_next_prebuffer()
                self._render_seq += 1
                self.current_track = None
                self.status = "idle"
                self.stream_url = ""
                self.last_error = ""
                self._ready_wav_path = None
                self.track_version_id += 1
                self.updated_at = time.time()
        if next_track is not None:
            self._activate_track(next_track)
        else:
            _cleanup_old_wav_files(keep_paths=None)
        return self.get_state()

    def handle_track_ended(self, reported_version_id: Optional[int]) -> Dict[str, Any]:
        with self._lock:
            if reported_version_id is not None and reported_version_id != self.track_version_id:
                return self.get_state()
            if self.status != "playing":
                return self.get_state()
            if self.repeat_one and self.current_track is not None:
                if self.stream_mode == "WAV" and self._ready_wav_path is not None and self._ready_wav_path.is_file():
                    self.track_version_id += 1
                    self._reset_playback_timer_locked(self._ready_wav_path)
                    self.updated_at = time.time()
                    logger.info("Repeat-1 replaying cached WAV: %s", self.current_track["title"])
                    return self.get_state()
                if self.stream_mode == "MP3-320":
                    self.kill_live_mp3()
                    self.track_version_id += 1
                    self.updated_at = time.time()
                    logger.info("Repeat-1 replaying MP3-320 stream: %s", self.current_track["title"])
                    return self.get_state()
                track_to_replay = self.current_track
                self._activate_track(track_to_replay)
                return self.get_state()
        return self.skip_next()

    def toggle_repeat_one(self) -> Dict[str, Any]:
        with self._lock:
            self.repeat_one = not self.repeat_one
            self.updated_at = time.time()
            return self.get_state()

    def shuffle_queue(self) -> Dict[str, Any]:
        with self._lock:
            if len(self.queue) > 1:
                random.shuffle(self.queue)
                self.updated_at = time.time()
        self._sync_next_prebuffer()
        return self.get_state()

    def shuffle_library(self, tracks: List[Dict[str, Any]]) -> Dict[str, Any]:
        if not tracks:
            raise HTTPException(status_code=404, detail="No audio files found in music library.")
        shuffled = [
            {
                "id": uuid.uuid4().hex[:10],
                "title": t["title"],
                "artist": t["artist"],
                "source": "local",
                "target": t["target"],
                "duration": t["duration"],
            }
            for t in tracks
        ]
        random.shuffle(shuffled)
        self.cancel_next_prebuffer()
        with self._lock:
            self.queue = shuffled[1:]
        self._activate_track(shuffled[0])
        return self.get_state()

    def set_pause_state(self, mode: str) -> Dict[str, Any]:
        retry_track: Optional[Dict[str, Any]] = None
        with self._lock:
            if self.current_track is None:
                self.status = "idle"
                self.updated_at = time.time()
                return self.get_state()
            if self.status == "buffering":
                return self.get_state()

            # Never fake "playing" when previous render errored or WAV file is missing -> retry cleanly!
            wav_missing = self.stream_mode == "WAV" and (
                self._ready_wav_path is None or not self._ready_wav_path.is_file()
            )
            if (self.status == "error" or wav_missing) and mode in ("resume", "toggle_play"):
                retry_track = self.current_track
            else:
                prev_status = self.status
                if mode == "pause":
                    self.status = "paused"
                elif mode == "resume":
                    self.status = "playing"
                elif mode == "toggle_play":
                    self.status = "paused" if self.status == "playing" else "playing"

                if prev_status == "playing" and self.status == "paused":
                    self._paused_at = time.time()
                elif prev_status == "paused" and self.status == "playing":
                    if self._paused_at is not None:
                        self._paused_total_sec += max(0.0, time.time() - self._paused_at)
                        self._paused_at = None
                self.updated_at = time.time()

        if retry_track is not None:
            logger.info("Retrying playback render for track: %s", retry_track["title"])
            self._activate_track(retry_track)
        return self.get_state()

    def stop(self) -> Dict[str, Any]:
        self.kill_active_stream()
        self.cancel_next_prebuffer()
        with self._lock:
            self._render_seq += 1
            self.current_track = None
            self.status = "idle"
            self.stream_url = ""
            self.last_error = ""
            self._ready_wav_path = None
            self._reset_playback_timer_locked(None)
            self.track_version_id += 1
            self.updated_at = time.time()
        _cleanup_old_wav_files(keep_paths=None)
        return self.get_state()

    def remove_queue(self, index: Optional[int]) -> Dict[str, Any]:
        with self._lock:
            if index is None or index < 0 or index >= len(self.queue):
                raise HTTPException(status_code=400, detail="Invalid queue index.")
            self.queue.pop(index)
            self.updated_at = time.time()
        self._sync_next_prebuffer()
        return self.get_state()

    def move_queue(self, from_index: Optional[int], to_index: Optional[int]) -> Dict[str, Any]:
        with self._lock:
            if (
                from_index is None
                or to_index is None
                or from_index < 0
                or from_index >= len(self.queue)
                or to_index < 0
                or to_index >= len(self.queue)
            ):
                raise HTTPException(status_code=400, detail="Invalid queue reorder indices.")
            item = self.queue.pop(from_index)
            self.queue.insert(to_index, item)
            self.updated_at = time.time()
        self._sync_next_prebuffer()
        return self.get_state()

    def clear_queue(self) -> Dict[str, Any]:
        with self._lock:
            self.queue.clear()
            self.updated_at = time.time()
        self.cancel_next_prebuffer()
        return self.get_state()


dock_state = DockStateManager()


# ---------------------------------------------------------------------------
# Zone 4: Lumei Smart Vibe & DJ Hotline Engine (SKILL-L33 Connected)
# ---------------------------------------------------------------------------
class LumeiVibeInterrogator:
    """Lumei DJ Console — LLM-Compiled Edge Heuristics (Zero-API YouTube Innertube Vibe Engine)."""

    CLUSTERS: Dict[str, Dict[str, Any]] = {
        "jpop_chill": {
            "name": "J-Pop Acoustic & First Take",
            "badge": "J-Pop Sunlit Chill",
            "insight": "Sunlit acoustic vocals and warm live sessions with zero fatigue",
            "keywords": ["yoasobi", "goose", "kobasolo", "yui", "aimyon", "first take", "j-pop", "anime"],
            "seeds": [
                {"artist": "THE FIRST TAKE", "query": "THE FIRST TAKE acoustic live session"},
                {"artist": "Goose house", "query": "Goose house acoustic cover"},
                {"artist": "kobasolo", "query": "kobasolo acoustic cover"},
                {"artist": "YUI", "query": "YUI acoustic live session"},
                {"artist": "Aimyon", "query": "Aimyon acoustic live"},
            ],
        },
        "indie_acoustic": {
            "name": "Indie Folk & Unplugged Live",
            "badge": "Acoustic Unplugged",
            "insight": "Organic acoustic guitar, intimate vocals, and natural live room warmth",
            "keywords": ["acoustic", "unplugged", "folk", "indie", "tiny desk", "john mayer", "norah"],
            "seeds": [
                {"artist": "NPR Tiny Desk", "query": "Tiny Desk Concert acoustic chill"},
                {"artist": "John Mayer", "query": "John Mayer acoustic live session"},
                {"artist": "Norah Jones", "query": "Norah Jones live acoustic"},
                {"artist": "Jack Johnson", "query": "Jack Johnson acoustic unplugged"},
                {"artist": "Indie Folk Session", "query": "Indie folk acoustic live session chill"},
            ],
        },
        "bossa_soul": {
            "name": "Jazz, Soul & Bossa Nova",
            "badge": "Bossa & Vocal Jazz",
            "insight": "Smooth seaside bossa nova and late-night vocal jazz grooves",
            "keywords": ["olivia", "lisa ono", "bossa", "jazz", "soul", "bill evans", "chet baker"],
            "seeds": [
                {"artist": "Olivia Ong", "query": "Olivia Ong live acoustic"},
                {"artist": "Lisa Ono", "query": "Lisa Ono bossa nova live"},
                {"artist": "Chet Baker", "query": "Chet Baker cool jazz vinyl"},
                {"artist": "Bill Evans Trio", "query": "Bill Evans Trio jazz piano"},
                {"artist": "Vocal Jazz Cafe", "query": "Vocal jazz live session acoustic"},
            ],
        },
        "piano_virtuoso": {
            "name": "Piano & Neoclassical",
            "badge": "Piano Sanctuary",
            "insight": "Delicate solo piano with wide negative space for calm focus",
            "keywords": ["piano", "classical", "yiruma", "rousseau", "olafur", "einaudi", "brubeck"],
            "seeds": [
                {"artist": "Yiruma", "query": "Yiruma relaxing solo piano"},
                {"artist": "Rousseau", "query": "Rousseau relaxing classical piano"},
                {"artist": "Ludovico Einaudi", "query": "Ludovico Einaudi live piano"},
                {"artist": "The Dave Brubeck Quartet", "query": "The Dave Brubeck Quartet cool jazz"},
            ],
        },
        "lofi_study": {
            "name": "Lofi & Deep Focus Beats",
            "badge": "Lofi Study Sanctuary",
            "insight": "Calm instrumental beats designed for effortless deep work",
            "keywords": ["lofi", "study", "ambient", "chillhop", "cafe", "beats"],
            "seeds": [
                {"artist": "Chillhop Acoustic", "query": "Chillhop relaxing piano guitar beats"},
                {"artist": "Quiet Quest", "query": "Quiet Quest calm study music"},
                {"artist": "Ambient Flow", "query": "Warm analog lofi chill beats"},
                {"artist": "Cafe Instrumental", "query": "Relaxing cafe jazz lofi instrumental"},
            ],
        },
    }

    NEGATIVE_WORDS = [
        "remix", "bass boost", "hard rock", "metal", "heavy distortion",
        "club mix", "party", "dance mix", "edm", "hardstyle", "full band tour",
        "extreme", "drum & bass", "nightcore", "parody", "trap",
    ]

    def __init__(self) -> None:
        self.cached_recs: List[Dict[str, Any]] = []
        self.last_track: str = ""
        self.last_cluster_key: str = "bossa_soul"
        self.is_fetching: bool = False
        self.lock = threading.Lock()

    def _innertube_search(
        self,
        query: str,
        badge: str,
        insight: str,
        default_author: str,
        apply_negative_filter: bool = True,
    ) -> List[Dict[str, Any]]:
        url = "https://www.youtube.com/youtubei/v1/search"
        payload = {
            "context": {"client": {"clientName": "WEB", "clientVersion": "2.20240101.00.00"}},
            "query": query,
        }
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        }
        req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers)
        candidates: List[Dict[str, Any]] = []
        seen_ids = set()
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                contents = (
                    data.get("contents", {})
                    .get("twoColumnSearchResultsRenderer", {})
                    .get("primaryContents", {})
                    .get("sectionListRenderer", {})
                    .get("contents", [])
                )
                for section in contents:
                    for it in section.get("itemSectionRenderer", {}).get("contents", []):
                        v = it.get("videoRenderer")
                        if not v:
                            continue
                        vid = v.get("videoId") or ""
                        title = v.get("title", {}).get("runs", [{}])[0].get("text", "")
                        channel = v.get("ownerText", {}).get("runs", [{}])[0].get("text", "")
                        duration = v.get("lengthText", {}).get("simpleText", "")
                        if not vid or not title or vid in seen_ids:
                            continue
                        if apply_negative_filter and any(neg in title.lower() for neg in self.NEGATIVE_WORDS):
                            continue
                        seen_ids.add(vid)
                        candidates.append(
                            {
                                "id": vid,
                                "title": title,
                                "author": channel or default_author,
                                "duration": duration,
                                "badge": badge,
                                "insight": insight,
                                "target": f"https://www.youtube.com/watch?v={vid}",
                                "query": f"{title} {channel}".strip(),
                                "source": "youtube",
                            }
                        )
        except (urllib.error.URLError, OSError, TimeoutError, json.JSONDecodeError) as exc:
            logger.warning("Zone 4 YouTube Innertube search warning (%s): %s", query, exc)
        return candidates

    def detect_cluster(self, current_title: str) -> str:
        if not current_title:
            return random.choice(["indie_acoustic", "jpop_chill", "bossa_soul", "piano_virtuoso"])
        low = current_title.lower()
        if any("\u3040" <= c <= "\u30ff" or "\u4e00" <= c <= "\u9fff" for c in current_title):
            return "jpop_chill"
        for k, cl in self.CLUSTERS.items():
            for kw in cl["keywords"]:
                if kw in low:
                    return k
        if any("\u0e00" <= c <= "\u0e7f" for c in current_title):
            return "indie_acoustic"
        return random.choice(["indie_acoustic", "jpop_chill", "bossa_soul", "piano_virtuoso"])

    def _worker_fetch(self, cluster_key: str) -> None:
        with self.lock:
            if self.is_fetching:
                return
            self.is_fetching = True

        try:
            self.last_cluster_key = cluster_key
            cluster = self.CLUSTERS.get(cluster_key, self.CLUSTERS["bossa_soul"])
            seed = random.choice(cluster["seeds"])
            candidates = self._innertube_search(
                query=seed["query"],
                badge=cluster["badge"],
                insight=cluster["insight"],
                default_author=seed["artist"],
                apply_negative_filter=True,
            )
            with self.lock:
                if candidates:
                    pool = candidates[:8]
                    self.cached_recs = random.sample(pool, min(3, len(pool)))
                else:
                    self.cached_recs = [
                        {
                            "id": "",
                            "title": f"{seed['artist']} - Acoustic Live Session",
                            "author": seed["artist"],
                            "duration": "",
                            "badge": cluster["badge"],
                            "insight": cluster["insight"],
                            "target": "",
                            "query": f"{seed['artist']} acoustic live",
                            "source": "youtube",
                        }
                    ]
        finally:
            with self.lock:
                self.is_fetching = False

    def get_recommendations(self, current_title: str = "") -> List[Dict[str, Any]]:
        need_initial = False
        with self.lock:
            if not self.cached_recs:
                need_initial = True

        if need_initial:
            cluster_key = self.detect_cluster(current_title)
            self.last_track = current_title or self.last_track
            self._worker_fetch(cluster_key)
        elif current_title and current_title != self.last_track:
            self.last_track = current_title
            cluster_key = self.detect_cluster(current_title)
            threading.Thread(target=self._worker_fetch, args=(cluster_key,), daemon=True).start()

        with self.lock:
            return list(self.cached_recs)

    def refresh(self, current_title: str = "") -> List[Dict[str, Any]]:
        choices = [k for k in self.CLUSTERS.keys() if k != self.last_cluster_key]
        cluster_key = random.choice(choices) if choices else "bossa_soul"
        self._worker_fetch(cluster_key)
        with self.lock:
            return list(self.cached_recs)

    def request_vibe(self, raw_prompt: str) -> List[Dict[str, Any]]:
        """Process DJ Hotline natural language request with SKILL-L33 aesthetic filtering."""
        prompt = (raw_prompt or "").strip()
        if not prompt:
            return self.refresh()

        cleaned = prompt
        fillers = [
            r"^(ขอเพลงอะไรก็ได้ของศิลปิน|ขอเพลงอะไรก็ได้ของ|ขอเพลงของศิลปิน|ขอเพลงของ|ขอเพลงแนว|ขอเพลง|ขอฟังเพลง|ขอฟัง)",
            r"^(ช่วยเปิดเพลง|ช่วยเปิด|อยากฟังเพลง|อยากฟัง|ช่วยหาเพลง|ช่วยหา|เปิดเพลง|เปิด)",
            r"^(เพลงแนว|เพลง|แนวศิลปิน|แนว)",
            r"^(please play|play song by|play song|play|can i have|recommend songs by|recommend songs|recommend)",
        ]
        for pattern in fillers:
            cleaned = re.sub(pattern, "", cleaned, flags=re.IGNORECASE).strip()

        cleaned = re.sub(r"(หน่อยครับ|หน่อยค่ะ|หน่อยนะ|หน่อย|ครับ|ค่ะ|จ้า|ด้วยครับ|ด้วยค่ะ)$", "", cleaned).strip()
        if not cleaned:
            cleaned = prompt

        low = cleaned.lower()
        if "japanese ai" in low or "ai music" in low or "ai generated" in low:
            badge_title = "AI Music"
            custom_insight = "🎙️ DJ Pick: Warm Japanese AI Ballad & J-Pop vocals"
        elif "reiki" in low or "healing" in low:
            badge_title = "Healing"
            custom_insight = "🎙️ DJ Pick: Restorative inner healing & ambient soundscape"
        elif "river flows" in low or "yiruma" in low:
            badge_title = "River Flows"
            custom_insight = "🎙️ DJ Pick: Solo piano flow state (River Flows in You style)"
        else:
            badge_title = cleaned[:16].strip()
            custom_insight = f'🎙️ Curated for your request: "{prompt[:35]}"'

        aesthetic_terms = [
            "live", "acoustic", "session", "unplugged", "first take", "bgm", "piano",
            "jazz", "bossa", "relaxing", "chill", "cafe", "cover", "lofi",
            "healing", "frequency", "reiki", "ai", "generated", "ballad",
            "ambient", "meditation", "432hz", "528hz", "#reikihealing",
        ]
        yt_query = cleaned if any(t in low for t in aesthetic_terms) else f"{cleaned} acoustic live session"

        candidates = self._innertube_search(
            query=yt_query,
            badge=f"📻 DJ: {badge_title}",
            insight=custom_insight,
            default_author=cleaned,
            apply_negative_filter=True,
        )
        if candidates:
            top_pool = candidates[:6]
            result = random.sample(top_pool, min(3, len(top_pool)))
            with self.lock:
                self.cached_recs = result
            return result

        # Fallback without aesthetic anchor or negative filter
        candidates = self._innertube_search(
            query=cleaned,
            badge=f"📻 DJ: {badge_title}",
            insight=custom_insight,
            default_author=cleaned,
            apply_negative_filter=False,
        )
        if candidates:
            result = candidates[:3]
            with self.lock:
                self.cached_recs = result
            return result

        fallback = [
            {
                "id": "",
                "title": f"{cleaned} - Acoustic Live Session",
                "author": cleaned,
                "duration": "",
                "badge": f"📻 DJ: {badge_title}",
                "insight": custom_insight,
                "target": "",
                "query": f"{cleaned} acoustic live",
                "source": "youtube",
            }
        ]
        with self.lock:
            self.cached_recs = fallback
        return fallback


vibe_interrogator = LumeiVibeInterrogator()


# ---------------------------------------------------------------------------
# FastAPI Lifespan & App Initialization
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(_app: FastAPI):
    MUSIC_LIBRARY_DIR.mkdir(parents=True, exist_ok=True)
    TEMP_WAV_DIR.mkdir(parents=True, exist_ok=True)
    _cleanup_old_wav_files(keep_paths=None)
    SILENCE_WAV_PATH.write_bytes(SILENT_WAV_BYTES)
    dock_state.start_watchdog()
    yield
    logger.info("Shutting down 30-Pin Wi-Fi Dock Streamer — terminating active jobs and temp files...")
    dock_state.shutdown_all()


app = FastAPI(
    title="30-Pin Wi-Fi Dock Streamer (Lumei Sound Deck)",
    version="1.0.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# API Endpoints
# ---------------------------------------------------------------------------
@app.get("/api/state")
async def get_state(
    pos: Optional[float] = Query(default=None),
    dur: Optional[float] = Query(default=None),
    ver: Optional[int] = Query(default=None),
) -> JSONResponse:
    if pos is not None or dur is not None:
        dock_state.update_player_telemetry(pos=pos, dur=dur, ver=ver)
    return JSONResponse(content=dock_state.get_state(), headers=NO_CACHE_HEADERS)


@app.post("/api/command")
async def post_command(cmd: CommandRequest) -> JSONResponse:
    action = cmd.action.strip().lower()

    if action == "play_now":
        if cmd.track is None:
            raise HTTPException(status_code=400, detail="Missing track payload.")
        state = dock_state.play_now(cmd.track)
    elif action == "add_queue":
        if cmd.track is None:
            raise HTTPException(status_code=400, detail="Missing track payload.")
        state = dock_state.add_queue(cmd.track)
    elif action in ("skip", "next"):
        state = dock_state.skip_next()
    elif action in ("ended", "track_ended"):
        ver = cmd.version if cmd.version is not None else cmd.track_version_id
        state = dock_state.handle_track_ended(ver)
    elif action in ("pause", "resume", "toggle_play"):
        state = dock_state.set_pause_state(action)
    elif action == "stop":
        state = dock_state.stop()
    elif action == "seek":
        state = dock_state.seek(cmd.position)
    elif action == "remove_queue":
        state = dock_state.remove_queue(cmd.index)
    elif action == "move_queue":
        state = dock_state.move_queue(cmd.index, cmd.to_index)
    elif action == "clear_queue":
        state = dock_state.clear_queue()
    elif action == "toggle_repeat_one":
        state = dock_state.toggle_repeat_one()
    elif action == "shuffle_queue":
        state = dock_state.shuffle_queue()
    elif action == "shuffle_library":
        tracks = scan_local_library()
        state = dock_state.shuffle_library(tracks)
    else:
        raise HTTPException(status_code=400, detail=f"Unknown command action: {action}")

    return JSONResponse(content=state, headers=NO_CACHE_HEADERS)


def _run_yt_dlp_search(query: str) -> List[Dict[str, Any]]:
    yt_dlp_bin = shutil.which("yt-dlp")
    if not yt_dlp_bin:
        raise RuntimeError("yt-dlp is not installed or not found in PATH.")

    cleaned = query.strip()
    is_url = cleaned.startswith("http://") or cleaned.startswith("https://")
    target = cleaned if is_url else f"ytsearch8:{cleaned}"

    cmd = [
        yt_dlp_bin,
        "--dump-json",
        "--flat-playlist",
        "--no-warnings",
        "--skip-download",
        "--",
        target,
    ]
    if is_url:
        cmd.insert(3, "--no-playlist")

    completed = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=25,
        check=False,
        **_popen_group_kwargs(),
    )

    if completed.returncode != 0 and not completed.stdout.strip():
        raise RuntimeError("YouTube search failed. Please verify the query or URL.")

    results: List[Dict[str, Any]] = []
    for line in completed.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue

        video_id = entry.get("id") or ""
        webpage_url = entry.get("webpage_url") or entry.get("url") or ""
        if webpage_url and not webpage_url.startswith("http"):
            webpage_url = f"https://www.youtube.com/watch?v={webpage_url}"
        elif not webpage_url and video_id:
            webpage_url = f"https://www.youtube.com/watch?v={video_id}"

        if not webpage_url:
            continue

        results.append(
            {
                "title": entry.get("title") or "Untitled Video",
                "artist": entry.get("channel") or entry.get("uploader") or "YouTube",
                "duration": format_duration(entry.get("duration")),
                "source": "youtube",
                "target": webpage_url,
            }
        )
    return results


@app.get("/api/search")
async def search_youtube(q: str = Query(..., min_length=1, max_length=300)) -> JSONResponse:
    try:
        items = await asyncio.to_thread(_run_yt_dlp_search, q)
    except subprocess.TimeoutExpired as exc:
        raise HTTPException(status_code=504, detail="YouTube search timed out.") from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    return JSONResponse(content={"results": items}, headers=NO_CACHE_HEADERS)


def scan_local_library() -> List[Dict[str, Any]]:
    MUSIC_LIBRARY_DIR.mkdir(parents=True, exist_ok=True)
    library_root = MUSIC_LIBRARY_DIR.resolve()
    tracks: List[Dict[str, Any]] = []

    for path in sorted(library_root.rglob("*")):
        if not path.is_file():
            continue
        ext = path.suffix.lower()
        if ext not in SUPPORTED_AUDIO_EXTENSIONS:
            continue

        rel_path = path.relative_to(library_root).as_posix()
        parent_folder = path.parent.name if path.parent != library_root else "Local Lossless"
        size_mb = round(path.stat().st_size / (1024 * 1024), 1)
        tracks.append(
            {
                "title": path.stem,
                "artist": parent_folder,
                "format": ext.lstrip(".").upper(),
                "size_mb": size_mb,
                "duration": f"{ext.lstrip('.').upper()} · {size_mb} MB",
                "source": "local",
                "target": rel_path,
            }
        )
    return tracks


@app.get("/api/library")
async def list_local_library() -> JSONResponse:
    tracks = scan_local_library()
    return JSONResponse(
        content={"library_path": str(MUSIC_LIBRARY_DIR.resolve()), "tracks": tracks},
        headers=NO_CACHE_HEADERS,
    )


@app.get("/api/recs/vibe")
async def get_vibe_recs() -> JSONResponse:
    state = dock_state.get_state()
    curr_title = state["current_track"]["title"] if state["current_track"] else ""
    recs = await asyncio.to_thread(vibe_interrogator.get_recommendations, curr_title)
    return JSONResponse(content=recs, headers=NO_CACHE_HEADERS)


@app.get("/api/recs/refresh")
async def refresh_vibe_recs() -> JSONResponse:
    state = dock_state.get_state()
    curr_title = state["current_track"]["title"] if state["current_track"] else ""
    recs = await asyncio.to_thread(vibe_interrogator.refresh, curr_title)
    return JSONResponse(content=recs, headers=NO_CACHE_HEADERS)


@app.post("/api/recs/request")
async def request_vibe_recs(req: VibeRequest) -> JSONResponse:
    recs = await asyncio.to_thread(vibe_interrogator.request_vibe, req.prompt)
    return JSONResponse(content=recs, headers=NO_CACHE_HEADERS)


def sanitize_filename(name: str, max_len: int = 120) -> str:
    """Convert a track title into a safe Windows/POSIX filename without extension."""
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " - ", name or "")
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .")
    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len].rstrip(" .")
    return cleaned or f"Dock_Track_{int(time.time())}"


@app.post("/api/save_current")
async def save_current_track() -> JSONResponse:
    state = dock_state.get_state()
    track = state.get("current_track")
    if track is None:
        raise HTTPException(status_code=400, detail="No active track to save.")

    if track.get("source") == "local":
        return JSONResponse(
            content={
                "saved": False,
                "already_exists": True,
                "filename": Path(track["target"]).name,
                "message": "This track is already in your local music library.",
            },
            headers=NO_CACHE_HEADERS,
        )

    if state.get("stream_mode") != "WAV":
        raise HTTPException(status_code=400, detail="Save is only available in WAV 16/44.1 mode (<= 600 MB).")

    wav_path = dock_state.get_ready_wav_path()
    if wav_path is None:
        raise HTTPException(status_code=409, detail="WAV file is still buffering. Please wait a moment.")

    title = (track.get("title") or "").strip()
    artist = (track.get("artist") or "").strip()
    if artist and artist.lower() not in ("youtube", "dj lumei", "unknown artist") and artist.lower() not in title.lower():
        raw_name = f"{title} - {artist}"
    else:
        raw_name = title

    safe_stem = sanitize_filename(raw_name)
    MUSIC_LIBRARY_DIR.mkdir(parents=True, exist_ok=True)
    library_root = MUSIC_LIBRARY_DIR.resolve()
    dest_path = (library_root / f"{safe_stem}.wav").resolve()

    try:
        dest_path.relative_to(library_root)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid destination filename.") from exc

    if dest_path.exists():
        return JSONResponse(
            content={
                "saved": True,
                "already_exists": True,
                "filename": dest_path.name,
                "message": f"Already saved in library: {dest_path.name}",
            },
            headers=NO_CACHE_HEADERS,
        )

    try:
        await asyncio.to_thread(shutil.copy2, wav_path, dest_path)
    except OSError as exc:
        logger.error("Failed to save WAV to library: %s", exc)
        raise HTTPException(status_code=500, detail="Unable to save WAV file to music library.") from exc

    logger.info("Saved WAV to music library: %s", dest_path)
    return JSONResponse(
        content={
            "saved": True,
            "already_exists": False,
            "filename": dest_path.name,
            "message": f"Saved to library: {dest_path.name}",
        },
        headers=NO_CACHE_HEADERS,
    )


# ---------------------------------------------------------------------------
# Audio Streaming Endpoints (True Finite WAV 16/44.1 + HTTP 206 Range Support)
# ---------------------------------------------------------------------------
@app.get("/stream/silence.wav")
async def stream_silence() -> Response:
    if not SILENCE_WAV_PATH.is_file():
        TEMP_WAV_DIR.mkdir(parents=True, exist_ok=True)
        SILENCE_WAV_PATH.write_bytes(SILENT_WAV_BYTES)
    return FileResponse(
        path=SILENCE_WAV_PATH,
        media_type="audio/wav",
        headers={
            **NO_CACHE_HEADERS,
            "Accept-Ranges": "bytes",
            "X-Content-Type-Options": "nosniff",
        },
    )


@app.get("/stream/current.wav")
async def stream_current_wav() -> Response:
    wav_path = dock_state.get_ready_wav_path()
    if wav_path is None:
        raise HTTPException(status_code=404, detail="WAV stream is not ready yet.")
    dock_state.mark_wav_stream_fetched()

    return FileResponse(
        path=wav_path,
        media_type="audio/wav",
        headers={
            **NO_CACHE_HEADERS,
            "Accept-Ranges": "bytes",
            "X-Content-Type-Options": "nosniff",
        },
    )


@app.get("/stream/current.mp3")
async def stream_current_mp3() -> StreamingResponse:
    state = dock_state.get_state()
    track = state["current_track"]
    if track is None:
        raise HTTPException(status_code=404, detail="No active track to stream.")

    pipeline = LiveMp3Pipeline(session_id=uuid.uuid4().hex, track=track)
    dock_state.register_mp3_pipeline(pipeline)

    try:
        pipeline.start()
    except HTTPException:
        dock_state.release_mp3_pipeline(pipeline)
        raise
    except (RuntimeError, OSError, ValueError) as exc:
        dock_state.release_mp3_pipeline(pipeline)
        logger.error("Failed to start MP3-320 stream: %s", exc)
        raise HTTPException(status_code=503, detail="Unable to start MP3-320 stream.") from exc

    async def mp3_chunk_generator():
        try:
            while True:
                chunk = await asyncio.to_thread(pipeline.read_chunk)
                if not chunk:
                    break
                yield chunk
        except asyncio.CancelledError:
            logger.info("Client disconnected from /stream/current.mp3")
            raise
        finally:
            dock_state.release_mp3_pipeline(pipeline)

    return StreamingResponse(
        mp3_chunk_generator(),
        media_type="audio/mpeg",
        headers={
            **NO_CACHE_HEADERS,
            "Accept-Ranges": "none",
            "X-Content-Type-Options": "nosniff",
        },
    )


# ---------------------------------------------------------------------------
# Frontend 1: /player — Strict ES5 + Legacy CSS for iPhone 4s (iOS 7.1.2)
# ---------------------------------------------------------------------------
PLAYER_HTML = """<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<title>LUMEI SOUND DECK</title>
<style type="text/css">
html, body {
    margin: 0;
    padding: 0;
    width: 100%;
    height: 100%;
    background-color: #000000;
    color: #ffffff;
    font-family: "Helvetica Neue", Helvetica, Arial, sans-serif;
    overflow: hidden;
    -webkit-text-size-adjust: 100%;
}
#shell {
    display: table;
    width: 100%;
    height: 100%;
    background-color: #000000;
}
#headerBar {
    display: table-row;
    height: 44px;
}
#headerCell {
    display: table-cell;
    vertical-align: middle;
    padding: 0 14px;
    border-bottom: 1px solid #220000;
}
#brandLabel {
    display: block;
    float: left;
    color: #ff2a2a;
    font-size: 13px;
    font-weight: bold;
    letter-spacing: 2px;
}
#statusPill {
    display: block;
    float: right;
    color: #ffffff;
    font-size: 11px;
    font-weight: bold;
    letter-spacing: 1px;
    padding: 3px 8px;
    border: 1px solid #ff2a2a;
}
#mainRow {
    display: table-row;
}
#mainCell {
    display: table-cell;
    vertical-align: middle;
    text-align: center;
    padding: 18px 16px;
}
#armButton {
    display: block;
    width: 90%;
    margin: 0 auto;
    padding: 32px 12px;
    background-color: #1a0000;
    color: #ff2a2a;
    border: 2px solid #ff2a2a;
    font-size: 20px;
    font-weight: bold;
    letter-spacing: 2px;
    text-align: center;
    -webkit-appearance: none;
    border-radius: 4px;
}
#armHint {
    display: block;
    margin-top: 14px;
    color: #888888;
    font-size: 12px;
}
#armedPanel {
    display: none;
    width: 100%;
}
#ledStatus {
    display: block;
    color: #ff2a2a;
    font-size: 13px;
    font-weight: bold;
    letter-spacing: 3px;
    margin-bottom: 16px;
}
#trackTitle {
    display: block;
    color: #ffffff;
    font-size: 20px;
    font-weight: bold;
    line-height: 26px;
    word-wrap: break-word;
    margin-bottom: 10px;
}
#trackArtist {
    display: block;
    color: #ff2a2a;
    font-size: 14px;
    line-height: 20px;
    word-wrap: break-word;
    margin-bottom: 18px;
}
#queueInfo {
    display: block;
    color: #888888;
    font-size: 12px;
    letter-spacing: 1px;
}
#footerRow {
    display: table-row;
    height: 36px;
}
#footerCell {
    display: table-cell;
    vertical-align: middle;
    text-align: center;
    border-top: 1px solid #1a1a1a;
    color: #666666;
    font-size: 11px;
    letter-spacing: 1px;
}
</style>
</head>
<body>
<div id="shell">
    <div id="headerBar">
        <div id="headerCell">
            <span id="brandLabel">LUMEI SOUND DECK</span>
            <span id="statusPill">STANDBY</span>
        </div>
    </div>

    <div id="mainRow">
        <div id="mainCell">
            <div id="armScreen">
                <button id="armButton" type="button" onclick="armDock()">TAP TO ARM DOCK</button>
                <span id="armHint">iPhone 4s 30-Pin Audio Receiver</span>
            </div>

            <div id="armedPanel">
                <span id="ledStatus">READY</span>
                <span id="trackTitle">Waiting for Remote...</span>
                <span id="trackArtist">Open /remote on your phone</span>
                <span id="queueInfo">QUEUE: 0</span>
            </div>
        </div>
    </div>

    <div id="footerRow">
        <div id="footerCell">HYBRID WAV 16/44.1 &middot; MP3 320K &middot; WI-FI DOCK</div>
    </div>
</div>

<audio id="dockAudio" preload="none"></audio>

<script type="text/javascript">
(function () {
    var audio = document.getElementById("dockAudio");
    var armScreen = document.getElementById("armScreen");
    var armedPanel = document.getElementById("armedPanel");
    var statusPill = document.getElementById("statusPill");
    var ledStatus = document.getElementById("ledStatus");
    var trackTitle = document.getElementById("trackTitle");
    var trackArtist = document.getElementById("trackArtist");
    var queueInfo = document.getElementById("queueInfo");
    var footerCell = document.getElementById("footerCell");

    var isArmed = false;
    var activeVersionId = -1;
    var activeStatus = "idle";
    var activeStreamUrl = "/stream/current.wav";
    var isPlayingRealTrack = false;
    var hasPlayedCurrent = false;
    var pendingAutoPlay = false;
    var lastEndedVersion = -1;
    var lastSeekId = -1;
    var pollInFlight = false;
    var retryTimer = null;

    function setText(el, text) {
        if (el) {
            el.innerHTML = "";
            el.appendChild(document.createTextNode(text));
        }
    }

    function sendCommand(payloadObj, onSuccess) {
        var xhr = new XMLHttpRequest();
        xhr.open("POST", "/api/command?_=" + new Date().getTime(), true);
        xhr.setRequestHeader("Content-Type", "application/json");
        xhr.onreadystatechange = function () {
            if (xhr.readyState === 4 && xhr.status === 200 && onSuccess) {
                try {
                    onSuccess(JSON.parse(xhr.responseText));
                } catch (e) {
                    // ignore malformed JSON
                }
            }
        };
        xhr.send(JSON.stringify(payloadObj));
    }

    function tryPlayAudio() {
        try {
            audio.play();
        } catch (e) {
            // iOS 7 fallback handled by canplay / retry timer
        }
    }

    function triggerTrackEnded() {
        if (isArmed && isPlayingRealTrack && activeStatus === "playing" && activeVersionId !== lastEndedVersion) {
            lastEndedVersion = activeVersionId;
            isPlayingRealTrack = false;
            hasPlayedCurrent = false;
            pendingAutoPlay = false;
            sendCommand({
                action: "track_ended",
                version: activeVersionId
            }, function (nextState) {
                applyState(nextState);
            });
        }
    }

    function checkClientEndOfTrack() {
        if (!isArmed || !isPlayingRealTrack || activeStatus !== "playing") {
            return;
        }
        if (activeVersionId === lastEndedVersion) {
            return;
        }
        var cur = audio.currentTime || 0;
        var dur = audio.duration;
        if (cur > 0.5) {
            hasPlayedCurrent = true;
        }
        if (audio.ended) {
            triggerTrackEnded();
            return;
        }
        if (hasPlayedCurrent && dur > 1 && isFinite(dur)) {
            if (cur >= dur - 0.35 || (audio.paused && cur >= dur - 1.2)) {
                triggerTrackEnded();
            }
        }
    }

    function startCurrentStream(streamUrl) {
        if (retryTimer) {
            clearTimeout(retryTimer);
            retryTimer = null;
        }
        activeStreamUrl = streamUrl || "/stream/current.wav";
        isPlayingRealTrack = true;
        hasPlayedCurrent = false;
        pendingAutoPlay = true;
        audio.src = activeStreamUrl + "?t=" + new Date().getTime();
        audio.load();
        tryPlayAudio();
        retryTimer = setTimeout(function () {
            if (isArmed && activeStatus === "playing" && pendingAutoPlay && audio.paused) {
                tryPlayAudio();
            }
        }, 650);
    }

    function applyPendingSeek(state) {
        if (!isArmed || !isPlayingRealTrack || state.stream_mode !== "WAV") {
            return;
        }
        if (typeof state.seek_id !== "number" || state.seek_id <= lastSeekId) {
            return;
        }
        if (typeof state.seek_target !== "number" || !isFinite(state.seek_target)) {
            lastSeekId = state.seek_id;
            return;
        }
        if (audio.readyState < 1) {
            return;
        }
        var target = state.seek_target;
        var dur = audio.duration;
        if (target < 0) {
            target = 0;
        }
        if (typeof dur === "number" && isFinite(dur) && dur > 1 && target > dur - 0.5) {
            target = dur - 0.5;
        }
        lastSeekId = state.seek_id;
        try {
            audio.currentTime = target;
            if (activeStatus === "playing" && audio.paused) {
                tryPlayAudio();
            }
        } catch (e) {
            // Safely ignore iOS 7 seek errors without interrupting playback
        }
    }

    function applyState(state) {
        if (!state) {
            return;
        }
        if (lastSeekId === -1 && typeof state.seek_id === "number") {
            lastSeekId = state.seek_id;
        }
        var track = state.current_track;
        var nextStatus = state.status || "idle";
        var nextVersion = state.track_version_id;
        var nextUrl = state.stream_url || "";
        var modeText = state.stream_mode === "MP3-320" ? "MP3 320K STREAM" : "WAV 16/44.1 PCM";
        var qLen = state.queue_length || 0;
        var repeatText = state.repeat_one ? "  |  REPEAT 1" : "";
        var readyText = state.next_ready ? "  |  NEXT READY" : "";

        setText(queueInfo, "QUEUE: " + qLen + readyText + repeatText);
        if (track && footerCell) {
            setText(footerCell, modeText + "  -  LUMEI SOUND DECK");
        }

        if (track) {
            setText(trackTitle, track.title || "Untitled");
            setText(trackArtist, track.artist || "");
        } else {
            setText(trackTitle, "Waiting for Remote...");
            setText(trackArtist, "Open /remote on your phone");
        }

        if (!isArmed) {
            setText(statusPill, "LOCKED");
            return;
        }

        if (nextStatus === "playing") {
            setText(statusPill, state.stream_mode === "MP3-320" ? "MP3" : "WAV");
            setText(ledStatus, "NOW PLAYING");
        } else if (nextStatus === "buffering") {
            setText(statusPill, "LOAD");
            setText(ledStatus, "BUFFERING...");
        } else if (nextStatus === "paused") {
            setText(statusPill, "PAUSED");
            setText(ledStatus, "PAUSED");
        } else if (nextStatus === "error") {
            setText(statusPill, "ERR");
            setText(ledStatus, "DECODE ERROR");
        } else {
            setText(statusPill, "ARMED");
            setText(ledStatus, "DOCK ARMED");
        }

        if (nextVersion !== activeVersionId) {
            activeVersionId = nextVersion;
            activeStatus = nextStatus;
            if (typeof state.seek_id === "number") {
                lastSeekId = state.seek_id;
            }
            if (track && nextStatus === "playing" && nextUrl) {
                startCurrentStream(nextUrl);
            } else {
                isPlayingRealTrack = false;
                pendingAutoPlay = false;
                audio.pause();
                audio.removeAttribute("src");
                audio.load();
            }
            return;
        }

        if (nextStatus !== activeStatus) {
            activeStatus = nextStatus;
            if (nextStatus === "buffering") {
                isPlayingRealTrack = false;
                pendingAutoPlay = false;
                audio.pause();
            } else if (nextStatus === "paused") {
                pendingAutoPlay = false;
                audio.pause();
            } else if (nextStatus === "playing" && track && nextUrl) {
                if (audio.src && audio.src.indexOf(nextUrl) !== -1) {
                    pendingAutoPlay = true;
                    tryPlayAudio();
                } else {
                    startCurrentStream(nextUrl);
                }
            } else if (nextStatus === "idle" || nextStatus === "error") {
                isPlayingRealTrack = false;
                pendingAutoPlay = false;
                audio.pause();
                audio.removeAttribute("src");
                audio.load();
            }
        }

        applyPendingSeek(state);
    }

    function pollState() {
        checkClientEndOfTrack();
        if (pollInFlight) {
            return;
        }
        pollInFlight = true;
        var url = "/api/state?_=" + new Date().getTime();
        if (isArmed && isPlayingRealTrack && activeVersionId > 0) {
            var curPos = audio.currentTime;
            var curDur = audio.duration;
            if (typeof curPos === "number" && isFinite(curPos) && curPos >= 0) {
                url += "&pos=" + curPos.toFixed(2) + "&ver=" + activeVersionId;
            }
            if (typeof curDur === "number" && isFinite(curDur) && curDur > 0) {
                url += "&dur=" + curDur.toFixed(2);
            }
        }
        var xhr = new XMLHttpRequest();
        xhr.open("GET", url, true);
        xhr.onreadystatechange = function () {
            if (xhr.readyState === 4) {
                pollInFlight = false;
                if (xhr.status === 200) {
                    try {
                        var data = JSON.parse(xhr.responseText);
                        applyState(data);
                    } catch (e) {
                        setText(ledStatus, "SYNC ERROR");
                    }
                } else {
                    setText(statusPill, "OFFLINE");
                }
            }
        };
        xhr.send(null);
    }

    audio.addEventListener("canplay", function () {
        if (isArmed && activeStatus === "playing" && pendingAutoPlay && audio.paused) {
            tryPlayAudio();
        }
    }, false);

    audio.addEventListener("playing", function () {
        pendingAutoPlay = false;
        hasPlayedCurrent = true;
    }, false);

    audio.addEventListener("timeupdate", function () {
        checkClientEndOfTrack();
    }, false);

    audio.addEventListener("ended", function () {
        triggerTrackEnded();
    }, false);

    window.armDock = function () {
        isArmed = true;
        armScreen.style.display = "none";
        armedPanel.style.display = "block";
        setText(statusPill, "ARMED");
        setText(ledStatus, "DOCK ARMED");

        // Unlock iOS 7 Safari User-Gesture Audio immediately inside onclick
        isPlayingRealTrack = false;
        audio.src = "/stream/silence.wav?_=" + new Date().getTime();
        audio.load();
        audio.play();

        pollState();
    };

    setInterval(pollState, 1500);
    pollState();
})();
</script>
</body>
</html>
"""


# ---------------------------------------------------------------------------
# Frontend 2: /remote — Modern Responsive Dark UI for Main Phone / Laptop
# ---------------------------------------------------------------------------
REMOTE_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
<meta name="theme-color" content="#0b0b0d">
<title>LUMEI SOUND DECK — Pure Line. Timeless Sound.</title>
<style>
  :root {
    --bg: #0b0b0d;
    --surface: #141418;
    --surface-2: #1c1c22;
    --border: #272730;
    --accent: #ff2a2a;
    --accent-soft: rgba(255, 42, 42, 0.14);
    --lumei-purple: #a855f7;
    --lumei-purple-soft: rgba(168, 85, 247, 0.15);
    --lumei-purple-border: rgba(168, 85, 247, 0.38);
    --text: #f5f5f7;
    --muted: #9898a6;
    --radius: 14px;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
    padding-bottom: 192px;
    -webkit-font-smoothing: antialiased;
  }
  header {
    position: sticky;
    top: 0;
    z-index: 20;
    background: rgba(11, 11, 13, 0.9);
    backdrop-filter: blur(12px);
    border-bottom: 1px solid var(--border);
    padding: 14px 16px;
  }
  .header-inner {
    max-width: 760px;
    margin: 0 auto;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
    min-width: 0;
  }
  .brand-text {
    display: flex;
    align-items: baseline;
    flex-wrap: wrap;
    gap: 0 5px;
    min-width: 0;
    line-height: 1.25;
  }
  .brand-main {
    font-weight: 700;
    letter-spacing: 0.08em;
    font-size: 14px;
    color: var(--text);
  }
  .brand-sep {
    color: var(--muted);
    font-size: 12px;
  }
  .brand-tagline {
    font-size: 12px;
    font-weight: 500;
    letter-spacing: 0.02em;
    color: var(--muted);
  }
  .led-dot {
    width: 9px;
    height: 9px;
    border-radius: 50%;
    background: var(--accent);
    box-shadow: 0 0 10px var(--accent);
    flex-shrink: 0;
  }
  .status-badge {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.08em;
    padding: 4px 10px;
    border-radius: 999px;
    background: var(--accent-soft);
    color: var(--accent);
    border: 1px solid rgba(255, 42, 42, 0.35);
    text-transform: uppercase;
  }
  main {
    max-width: 760px;
    margin: 0 auto;
    padding: 16px;
  }
  .tabs {
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 6px;
    background: var(--surface);
    padding: 6px;
    border-radius: var(--radius);
    border: 1px solid var(--border);
    margin-bottom: 16px;
  }
  .tab-btn {
    border: none;
    background: transparent;
    color: var(--muted);
    font-weight: 600;
    font-size: 13px;
    padding: 10px 8px;
    border-radius: 10px;
    cursor: pointer;
    transition: background 0.15s ease, color 0.15s ease;
    white-space: nowrap;
  }
  .tab-btn.active {
    background: var(--accent);
    color: #ffffff;
  }
  .tab-btn.tab-dj.active {
    background: linear-gradient(135deg, #9333ea, #6366f1);
    color: #ffffff;
    box-shadow: 0 0 14px rgba(168, 85, 247, 0.35);
  }
  /* ZONE 4: Lumei Smart Vibe & DJ Hotline (SKILL-L33 Purple Theme) */
  .dj-card-shell {
    background: linear-gradient(180deg, rgba(168, 85, 247, 0.06), rgba(20, 20, 26, 0.96));
    border: 1px solid rgba(168, 85, 247, 0.28);
    border-radius: var(--radius);
    padding: 14px;
  }
  .dj-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-bottom: 12px;
    flex-wrap: wrap;
  }
  .dj-title {
    font-size: 13px;
    font-weight: 700;
    letter-spacing: 0.02em;
    color: #e2e8f0;
    display: flex;
    align-items: center;
    gap: 6px;
  }
  .server-pill {
    font-size: 11px;
    font-weight: 600;
    color: #86efac;
    background: rgba(34, 197, 94, 0.14);
    border: 1px solid rgba(34, 197, 94, 0.42);
    padding: 3px 10px;
    border-radius: 999px;
    white-space: nowrap;
  }
  .server-pill.warn {
    color: #fcd34d;
    background: rgba(245, 158, 11, 0.15);
    border-color: rgba(245, 158, 11, 0.45);
  }
  .server-pill.offline {
    color: #fca5a5;
    background: rgba(239, 68, 68, 0.16);
    border-color: rgba(239, 68, 68, 0.48);
  }
  .dj-hotline-box {
    background: rgba(255, 255, 255, 0.02);
    border: 1px solid rgba(168, 85, 247, 0.24);
    border-radius: 12px;
    padding: 10px;
    margin-bottom: 12px;
  }
  .dj-input-row {
    display: flex;
    gap: 8px;
  }
  .dj-input {
    flex: 1;
    min-width: 0;
    background: rgba(255, 255, 255, 0.05) !important;
    border: 1px solid rgba(168, 85, 247, 0.34) !important;
    border-radius: 10px !important;
    padding: 10px 12px !important;
    font-size: 14px !important;
    color: #ffffff !important;
  }
  .dj-input:focus {
    border-color: var(--lumei-purple) !important;
    box-shadow: 0 0 12px rgba(168, 85, 247, 0.28);
  }
  .dj-btn-group {
    display: flex;
    gap: 6px;
    flex-shrink: 0;
  }
  .btn-purple {
    background: linear-gradient(135deg, rgba(147, 51, 234, 0.85), rgba(99, 102, 241, 0.85));
    border-color: rgba(168, 85, 247, 0.65);
    color: #ffffff;
  }
  .hotline-chips {
    display: flex;
    gap: 6px;
    margin-top: 9px;
    flex-wrap: wrap;
  }
  .hotline-chip {
    font-size: 12px;
    color: #cbd5e1;
    background: rgba(255, 255, 255, 0.04);
    border: 1px solid rgba(255, 255, 255, 0.1);
    padding: 5px 10px;
    border-radius: 999px;
    cursor: pointer;
    transition: all 0.15s ease;
    user-select: none;
  }
  .hotline-chip:hover, .hotline-chip:active {
    background: rgba(168, 85, 247, 0.22);
    border-color: rgba(168, 85, 247, 0.55);
    color: #f3e8ff;
  }
  .rec-card {
    background: rgba(255, 255, 255, 0.025);
    border: 1px solid rgba(255, 255, 255, 0.07);
    border-radius: 12px;
    padding: 11px 12px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }
  .rec-top {
    display: flex;
    align-items: center;
    gap: 7px;
    flex-wrap: wrap;
    margin-bottom: 4px;
  }
  .vibe-badge {
    background: rgba(168, 85, 247, 0.16);
    color: #d8b4fe;
    border: 1px solid rgba(168, 85, 247, 0.45);
    padding: 2px 8px;
    border-radius: 6px;
    font-size: 11px;
    font-weight: 600;
    white-space: nowrap;
  }
  .rec-title {
    font-size: 14px;
    font-weight: 600;
    color: #f8fafc;
    line-height: 1.3;
  }
  .rec-sub {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    font-size: 12px;
    color: var(--muted);
  }
  .rec-insight {
    color: #93c5fd;
  }
  .panel { display: none; }
  .panel.active { display: block; }
  .search-row {
    display: flex;
    gap: 8px;
    margin-bottom: 14px;
  }
  input[type="text"] {
    flex: 1;
    min-width: 0;
    background: var(--surface);
    color: var(--text);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 12px 14px;
    font-size: 15px;
    outline: none;
  }
  input[type="text"]:focus {
    border-color: var(--accent);
  }
  .btn {
    border: 1px solid var(--border);
    background: var(--surface-2);
    color: var(--text);
    font-weight: 600;
    font-size: 13px;
    padding: 10px 14px;
    border-radius: 10px;
    cursor: pointer;
    white-space: nowrap;
  }
  .btn:active { transform: scale(0.97); }
  .btn-primary {
    background: var(--accent);
    border-color: var(--accent);
    color: #ffffff;
  }
  .btn-ghost {
    background: transparent;
    color: var(--muted);
  }
  .btn-sm {
    padding: 7px 11px;
    font-size: 12px;
    border-radius: 8px;
  }
  .list {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 12px 14px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }
  .meta {
    min-width: 0;
    flex: 1;
  }
  .title {
    font-weight: 600;
    font-size: 14px;
    line-height: 1.35;
    margin-bottom: 3px;
    overflow: hidden;
    text-overflow: ellipsis;
    display: -webkit-box;
    -webkit-line-clamp: 2;
    -webkit-box-orient: vertical;
  }
  .sub {
    color: var(--muted);
    font-size: 12px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .actions {
    display: flex;
    gap: 6px;
    flex-shrink: 0;
  }
  .empty {
    text-align: center;
    color: var(--muted);
    font-size: 13px;
    padding: 28px 16px;
    background: var(--surface);
    border: 1px dashed var(--border);
    border-radius: var(--radius);
  }
  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin: 22px 0 10px;
  }
  .section-title {
    font-size: 12px;
    font-weight: 700;
    letter-spacing: 0.1em;
    color: var(--muted);
    text-transform: uppercase;
  }
  .now-playing {
    position: fixed;
    left: 0;
    right: 0;
    bottom: 0;
    z-index: 30;
    background: rgba(18, 18, 22, 0.96);
    backdrop-filter: blur(14px);
    border-top: 1px solid var(--border);
    padding: 12px 16px calc(12px + env(safe-area-inset-bottom));
  }
  .np-inner {
    max-width: 760px;
    margin: 0 auto;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }
  .np-meta {
    min-width: 0;
    flex: 1;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }
  .np-text {
    min-width: 0;
    flex: 1;
  }
  .btn-save {
    background: rgba(34, 197, 94, 0.14);
    border: 1px solid rgba(34, 197, 94, 0.45);
    color: #86efac;
    padding: 7px 11px;
    font-size: 12px;
    font-weight: 600;
    border-radius: 9px;
    cursor: pointer;
    white-space: nowrap;
    flex-shrink: 0;
  }
  .btn-save:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }
  .btn-save.saved {
    background: rgba(34, 197, 94, 0.28);
    border-color: #22c55e;
    color: #ffffff;
  }
  .mode-pill {
    display: inline-block;
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 0.06em;
    padding: 2px 7px;
    border-radius: 999px;
    margin-left: 6px;
    vertical-align: middle;
  }
  .mode-wav {
    background: rgba(34, 197, 94, 0.16);
    color: #86efac;
    border: 1px solid rgba(34, 197, 94, 0.4);
  }
  .mode-mp3 {
    background: rgba(245, 158, 11, 0.16);
    color: #fcd34d;
    border: 1px solid rgba(245, 158, 11, 0.45);
  }
  .q-pill {
    display: inline-block;
    font-size: 10px;
    font-weight: 700;
    padding: 1px 6px;
    border-radius: 6px;
    margin-left: 6px;
    vertical-align: middle;
  }
  .q-ready {
    background: rgba(34, 197, 94, 0.16);
    color: #86efac;
    border: 1px solid rgba(34, 197, 94, 0.4);
  }
  .q-buffering {
    background: rgba(168, 85, 247, 0.18);
    color: #d8b4fe;
    border: 1px solid rgba(168, 85, 247, 0.42);
  }
  .q-mp3 {
    background: rgba(245, 158, 11, 0.16);
    color: #fcd34d;
    border: 1px solid rgba(245, 158, 11, 0.4);
  }
  .np-label {
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 0.1em;
    color: var(--accent);
    text-transform: uppercase;
    margin-bottom: 2px;
  }
  .np-title {
    font-size: 14px;
    font-weight: 700;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .np-artist {
    font-size: 12px;
    color: var(--muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .np-controls {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-shrink: 0;
  }
  .np-seek-row {
    max-width: 760px;
    margin: 8px auto 0;
    display: none;
    align-items: center;
    gap: 10px;
  }
  .time-text {
    font-size: 11px;
    font-variant-numeric: tabular-nums;
    color: var(--muted);
    min-width: 36px;
    text-align: center;
  }
  .seek-slider {
    flex: 1;
    -webkit-appearance: none;
    appearance: none;
    height: 5px;
    border-radius: 999px;
    background: #2b2b36;
    outline: none;
    accent-color: var(--accent);
    cursor: pointer;
  }
  .seek-slider::-webkit-slider-thumb {
    -webkit-appearance: none;
    appearance: none;
    width: 16px;
    height: 16px;
    border-radius: 50%;
    background: var(--accent);
    box-shadow: 0 0 8px rgba(255, 42, 42, 0.55);
    cursor: pointer;
  }
  .seek-slider:disabled {
    opacity: 0.35;
    cursor: not-allowed;
  }
  .btn-toggle-active {
    background: var(--accent-soft);
    border-color: var(--accent);
    color: var(--accent);
    box-shadow: 0 0 12px rgba(255, 42, 42, 0.25);
  }
  .lib-toolbar {
    display: flex;
    gap: 8px;
    margin-bottom: 12px;
  }
  .lib-toolbar .btn {
    flex: 1;
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
  }
  .queue-actions {
    display: flex;
    gap: 6px;
  }
  @media (max-width: 560px) {
    .brand-text {
      flex-direction: column;
      align-items: flex-start;
    }
    .brand-sep {
      display: none;
    }
    .brand-tagline {
      font-size: 11px;
    }
    .dj-input-row {
      flex-direction: column;
    }
    .dj-btn-group {
      display: grid;
      grid-template-columns: 1fr 1fr;
    }
    .rec-card {
      flex-direction: column;
      align-items: stretch;
    }
    .rec-card .actions {
      display: grid;
      grid-template-columns: 1fr 1fr;
    }
    .np-inner {
      flex-direction: column;
      align-items: stretch;
      gap: 10px;
    }
    .np-controls {
      display: grid;
      grid-template-columns: 1.2fr 1fr 1.15fr 0.85fr;
      gap: 6px;
    }
    .np-controls .btn {
      padding: 10px 6px;
      font-size: 12px;
      text-align: center;
    }
  }
  .toast {
    position: fixed;
    top: 68px;
    left: 50%;
    transform: translateX(-50%);
    background: #1f1f26;
    color: #fff;
    border: 1px solid var(--accent);
    padding: 8px 14px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
    opacity: 0;
    pointer-events: none;
    transition: opacity 0.2s ease;
    z-index: 40;
  }
  .toast.show { opacity: 1; }
</style>
</head>
<body>
<header>
  <div class="header-inner">
    <div class="brand">
      <span class="led-dot"></span>
      <span class="brand-text">
        <span class="brand-main">LUMEI SOUND DECK</span>
        <span class="brand-sep"> &mdash; </span>
        <span class="brand-tagline">Pure Line. Timeless Sound.</span>
      </span>
    </div>
    <span id="dockStatusBadge" class="status-badge">IDLE</span>
  </div>
</header>

<div id="toast" class="toast"></div>

<main>
  <div class="tabs">
    <button id="tabDj" class="tab-btn tab-dj active" onclick="switchTab('dj')">&#128251; DJ Lumei</button>
    <button id="tabYoutube" class="tab-btn" onclick="switchTab('youtube')">YouTube</button>
    <button id="tabLibrary" class="tab-btn" onclick="switchTab('library')">Local Lossless</button>
  </div>

  <!-- Tab 1: Zone 4 Lumei Smart Vibe & DJ Hotline (SKILL-L33) -->
  <section id="panelDj" class="panel active">
    <div class="dj-card-shell">
      <div class="dj-header">
        <div class="dj-title">
          <span>&#128251;</span>
          <span>ASK LUMEI &mdash; What are we listening to today?</span>
        </div>
        <span id="serverHealthPill" class="server-pill">&#9679; Checking server...</span>
      </div>

      <div class="dj-hotline-box">
        <form class="dj-input-row" onsubmit="submitDJRequest(event)">
          <input id="djRequestInput" class="dj-input" type="text"
                 placeholder="&#127897;&#65039; Ask DJ Lumei... e.g. AI Music, #reikihealing, River Flows in You, vocal jazz"
                 autocomplete="off">
          <div class="dj-btn-group">
            <button class="btn btn-purple" type="submit">&#127897;&#65039; Request</button>
            <button class="btn" type="button" onclick="refreshVibeRecs()">&#127922; Random Vibe</button>
          </div>
        </form>
        <div class="hotline-chips">
          <span class="hotline-chip" onclick="quickDJRequest('Japanese AI generated music ballad J-Pop')">&#129302; AI Music</span>
          <span class="hotline-chip" onclick="quickDJRequest('vocal jazz live session acoustic')">&#9749; Vocal Jazz Live</span>
          <span class="hotline-chip" onclick="quickDJRequest('River Flows in You relaxing piano solo instrumental flow study')">&#127929; BGM Piano</span>
          <span class="hotline-chip" onclick="quickDJRequest('THE FIRST TAKE acoustic chill')">&#127897;&#65039; The First Take</span>
          <span class="hotline-chip" onclick="quickDJRequest('#reikihealing healing frequency inner healing relaxing')">&#127807; Healing</span>
        </div>
      </div>

      <div id="recsList" class="list">
        <div class="empty">Tuning Vibe recommendations via Edge Heuristics...</div>
      </div>
    </div>
  </section>

  <!-- Tab 2: YouTube Search / Direct URL -->
  <section id="panelYoutube" class="panel">
    <form class="search-row" onsubmit="handleSearch(event)">
      <input id="ytInput" type="text" placeholder="Search YouTube or paste URL..." autocomplete="off">
      <button id="ytSearchBtn" class="btn btn-primary" type="submit">Search</button>
    </form>
    <div id="ytResults" class="list">
      <div class="empty">Search a song or paste a YouTube link to stream bit-perfect 16-bit/44.1kHz WAV PCM to your 30-pin dock.</div>
    </div>
  </section>

  <!-- Tab 2: Local Lossless Library -->
  <section id="panelLibrary" class="panel">
    <div class="lib-toolbar">
      <button class="btn btn-primary" type="button" onclick="sendCmd({ action: 'shuffle_library' })">&#128256; Shuffle All Music</button>
      <button class="btn" type="button" onclick="loadLibrary()">&#8635; Refresh</button>
    </div>
    <div class="search-row">
      <input id="libFilter" type="text" placeholder="Filter FLAC / WAV / M4A / MP3..." oninput="renderLibrary()">
    </div>
    <div id="libList" class="list">
      <div class="empty">Loading local music library...</div>
    </div>
  </section>

  <!-- Queue Section -->
  <div class="section-head">
    <span id="queueHeader" class="section-title">Up Next Queue (0)</span>
    <div class="queue-actions">
      <button class="btn btn-ghost btn-sm" type="button" onclick="sendCmd({ action: 'shuffle_queue' })">&#128256; Shuffle</button>
      <button class="btn btn-ghost btn-sm" type="button" onclick="sendCmd({ action: 'clear_queue' })">Clear</button>
    </div>
  </div>
  <div id="queueList" class="list">
    <div class="empty">Queue is empty.</div>
  </div>
</main>

<div class="now-playing">
  <div class="np-inner">
    <div class="np-meta">
      <div class="np-text">
        <div id="npLabel" class="np-label">IDLE</div>
        <div id="npTitle" class="np-title">Nothing playing</div>
        <div id="npArtist" class="np-artist">Select a track above</div>
      </div>
      <button id="btnSaveTrack" class="btn-save" type="button" onclick="saveCurrentTrack()" style="display:none;">&#128190; Save</button>
    </div>
    <div class="np-controls">
      <button id="btnPlayPause" class="btn btn-primary" type="button" onclick="sendCmd({ action: 'toggle_play' })">Play</button>
      <button class="btn" type="button" onclick="sendCmd({ action: 'skip' })">Next &#9197;</button>
      <button id="btnRepeatOne" class="btn" type="button" onclick="sendCmd({ action: 'toggle_repeat_one' })">&#128258; Repeat 1</button>
      <button class="btn btn-ghost" type="button" onclick="sendCmd({ action: 'stop' })">Stop</button>
    </div>
  </div>
  <div id="seekRow" class="np-seek-row">
    <span id="timeCurrent" class="time-text">0:00</span>
    <input id="seekSlider" class="seek-slider" type="range" min="0" max="100" step="0.5" value="0" disabled>
    <span id="timeDuration" class="time-text">0:00</span>
  </div>
</div>

<script>
  let libraryTracks = [];
  let lumeiRecs = [];
  let lastState = null;
  let savedVersionId = -1;
  let isDragging = false;
  let seekLockUntil = 0;

  function formatTime(sec) {
    if (typeof sec !== "number" || !isFinite(sec) || sec < 0) return "0:00";
    const total = Math.floor(sec);
    const hrs = Math.floor(total / 3600);
    const mins = Math.floor((total % 3600) / 60);
    const secs = total % 60;
    const pad = (n) => (n < 10 ? "0" + n : String(n));
    return hrs > 0 ? `${hrs}:${pad(mins)}:${pad(secs)}` : `${mins}:${pad(secs)}`;
  }

  (function initSeekSlider() {
    const slider = document.getElementById("seekSlider");
    const timeCur = document.getElementById("timeCurrent");
    if (!slider) return;

    const startDrag = () => { isDragging = true; };
    const releaseSafety = () => {
      setTimeout(() => { isDragging = false; }, 120);
    };

    slider.addEventListener("pointerdown", startDrag);
    slider.addEventListener("touchstart", startDrag, { passive: true });
    slider.addEventListener("mousedown", startDrag);
    slider.addEventListener("pointercancel", releaseSafety);
    slider.addEventListener("touchend", releaseSafety, { passive: true });

    slider.addEventListener("input", () => {
      isDragging = true;
      if (timeCur) timeCur.textContent = formatTime(parseFloat(slider.value));
    });

    slider.addEventListener("change", () => {
      const targetPos = parseFloat(slider.value);
      isDragging = false;
      seekLockUntil = Date.now() + 2500;
      if (timeCur) timeCur.textContent = formatTime(targetPos);
      if (isFinite(targetPos) && targetPos >= 0) {
        sendCmd({ action: "seek", position: targetPos });
      }
    });
  })();

  function showToast(msg) {
    const el = document.getElementById("toast");
    el.textContent = msg;
    el.classList.add("show");
    clearTimeout(el._timer);
    el._timer = setTimeout(() => el.classList.remove("show"), 2000);
  }

  function escapeHtml(text) {
    const div = document.createElement("div");
    div.textContent = text || "";
    return div.innerHTML;
  }

  function switchTab(tab) {
    document.getElementById("tabDj").classList.toggle("active", tab === "dj");
    document.getElementById("tabYoutube").classList.toggle("active", tab === "youtube");
    document.getElementById("tabLibrary").classList.toggle("active", tab === "library");
    document.getElementById("panelDj").classList.toggle("active", tab === "dj");
    document.getElementById("panelYoutube").classList.toggle("active", tab === "youtube");
    document.getElementById("panelLibrary").classList.toggle("active", tab === "library");
    if (tab === "library" && libraryTracks.length === 0) {
      loadLibrary();
    }
    if (tab === "dj" && lumeiRecs.length === 0) {
      loadVibeRecs();
    }
  }

  function renderRecs(recs) {
    const container = document.getElementById("recsList");
    lumeiRecs = Array.isArray(recs) ? recs : [];
    if (!lumeiRecs.length) {
      container.innerHTML = '<div class="empty">Tuning Vibe recommendations...</div>';
      return;
    }
    container.innerHTML = "";
    lumeiRecs.forEach((r, idx) => {
      const card = document.createElement("div");
      card.className = "rec-card";
      card.innerHTML = `
        <div class="meta">
          <div class="rec-top">
            <span class="vibe-badge">${escapeHtml(r.badge || "Resonance Vibe")}</span>
            <span class="rec-title">${escapeHtml(r.title)}</span>
          </div>
          <div class="rec-sub">
            <span>&#128100; ${escapeHtml(r.author || "Artist")}</span>
            <span class="rec-insight">&#128161; ${escapeHtml(r.insight || "The First Take Standard")}</span>
          </div>
        </div>
        <div class="actions">
          <button class="btn btn-purple btn-sm" type="button">&#9654; Play Now</button>
          <button class="btn btn-sm" type="button">+ Queue</button>
        </div>
      `;
      const [playBtn, queueBtn] = card.querySelectorAll("button");
      playBtn.onclick = () => triggerZone4Rec(idx, "play_now");
      queueBtn.onclick = () => triggerZone4Rec(idx, "add_queue");
      container.appendChild(card);
    });
  }

  async function triggerZone4Rec(idx, action) {
    const rec = lumeiRecs[idx];
    if (!rec) return;
    let targetUrl = rec.target || (rec.id ? `https://www.youtube.com/watch?v=${rec.id}` : "");
    let track = {
      title: rec.title,
      artist: rec.author || "DJ Lumei",
      source: "youtube",
      target: targetUrl,
      duration: rec.duration || rec.badge || "DJ Vibe"
    };
    if (!targetUrl && rec.query) {
      showToast("Resolving YouTube stream link...");
      try {
        const res = await fetch("/api/search?q=" + encodeURIComponent(rec.query));
        const data = await res.json();
        if (res.ok && data.results && data.results.length > 0) {
          track = data.results[0];
        } else {
          showToast("No playable link found for this track");
          return;
        }
      } catch (err) {
        showToast("Connection error");
        return;
      }
    }
    await sendCmd({ action: action, track: track });
  }

  async function loadVibeRecs() {
    const container = document.getElementById("recsList");
    container.innerHTML = '<div class="empty" style="color:#c084fc;">&#10024; Tuning Vibe recommendations via Edge Heuristics...</div>';
    try {
      const res = await fetch("/api/recs/vibe?_=" + Date.now(), { cache: "no-store" });
      if (res.ok) {
        renderRecs(await res.json());
      }
    } catch (err) {
      container.innerHTML = '<div class="empty">Failed to load Vibe recommendations. Tap Random Vibe to retry.</div>';
    }
  }

  async function submitDJRequest(event) {
    if (event) event.preventDefault();
    const input = document.getElementById("djRequestInput");
    const prompt = input ? input.value.trim() : "";
    if (!prompt) {
      refreshVibeRecs();
      return;
    }
    const container = document.getElementById("recsList");
    container.innerHTML = `<div class="empty" style="color:#c084fc;">&#128251; DJ Lumei tuning your request: "${escapeHtml(prompt)}"...</div>`;
    try {
      const res = await fetch("/api/recs/request", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ prompt: prompt })
      });
      const data = await res.json();
      renderRecs(data);
      showToast(`Curated for: "${prompt.slice(0, 24)}"`);
    } catch (err) {
      showToast("Request failed. Please try again.");
      loadVibeRecs();
    }
  }

  function quickDJRequest(prompt) {
    const input = document.getElementById("djRequestInput");
    if (input) input.value = prompt;
    submitDJRequest();
  }

  async function refreshVibeRecs() {
    const input = document.getElementById("djRequestInput");
    if (input) input.value = "";
    const container = document.getElementById("recsList");
    container.innerHTML = '<div class="empty" style="color:#c084fc;">&#127922; Scouting fresh tracks from YouTube...</div>';
    try {
      const res = await fetch("/api/recs/refresh?_=" + Date.now(), { cache: "no-store" });
      const data = await res.json();
      renderRecs(data);
      showToast("Fresh Vibe tuned");
    } catch (err) {
      showToast("Failed to refresh Vibe");
    }
  }

  async function sendCmd(payload) {
    try {
      const res = await fetch("/api/command", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        showToast(err.detail || "Command failed");
        return;
      }
      const state = await res.json();
      renderState(state);
      if (payload.action === "play_now") showToast("Playing on Sound Deck");
      if (payload.action === "add_queue") showToast("Added to Queue");
      if (payload.action === "shuffle_library") showToast("Shuffling Music Library");
      if (payload.action === "shuffle_queue") showToast("Queue Shuffled");
      if (payload.action === "toggle_repeat_one") showToast(state.repeat_one ? "Repeat 1: ON (BGM Loop)" : "Repeat 1: OFF");
    } catch (err) {
      showToast("Connection error");
    }
  }

  async function handleSearch(event) {
    event.preventDefault();
    const input = document.getElementById("ytInput");
    const btn = document.getElementById("ytSearchBtn");
    const container = document.getElementById("ytResults");
    const query = input.value.trim();
    if (!query) return;

    btn.disabled = true;
    btn.textContent = "...";
    container.innerHTML = '<div class="empty">Searching YouTube via yt-dlp...</div>';

    try {
      const res = await fetch("/api/search?q=" + encodeURIComponent(query));
      const data = await res.json();
      if (!res.ok) {
        container.innerHTML = `<div class="empty">${escapeHtml(data.detail || "Search failed")}</div>`;
        return;
      }
      renderSearchResults(data.results || []);
    } catch (err) {
      container.innerHTML = '<div class="empty">Network error while searching.</div>';
    } finally {
      btn.disabled = false;
      btn.textContent = "Search";
    }
  }

  function renderSearchResults(items) {
    const container = document.getElementById("ytResults");
    if (!items.length) {
      container.innerHTML = '<div class="empty">No results found.</div>';
      return;
    }
    container.innerHTML = "";
    items.forEach((item) => {
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `
        <div class="meta">
          <div class="title">${escapeHtml(item.title)}</div>
          <div class="sub">${escapeHtml(item.artist)} &middot; ${escapeHtml(item.duration)}</div>
        </div>
        <div class="actions">
          <button class="btn btn-primary btn-sm" type="button">Play</button>
          <button class="btn btn-sm" type="button">+ Queue</button>
        </div>
      `;
      const [playBtn, queueBtn] = card.querySelectorAll("button");
      playBtn.onclick = () => sendCmd({ action: "play_now", track: item });
      queueBtn.onclick = () => sendCmd({ action: "add_queue", track: item });
      container.appendChild(card);
    });
  }

  async function loadLibrary() {
    const container = document.getElementById("libList");
    container.innerHTML = '<div class="empty">Scanning local music library...</div>';
    try {
      const res = await fetch("/api/library?_=" + Date.now());
      const data = await res.json();
      libraryTracks = data.tracks || [];
      renderLibrary();
    } catch (err) {
      container.innerHTML = '<div class="empty">Failed to load local library.</div>';
    }
  }

  function renderLibrary() {
    const container = document.getElementById("libList");
    const keyword = document.getElementById("libFilter").value.trim().toLowerCase();
    const filtered = libraryTracks.filter((t) =>
      !keyword ||
      t.title.toLowerCase().includes(keyword) ||
      t.artist.toLowerCase().includes(keyword) ||
      t.format.toLowerCase().includes(keyword)
    );

    if (!filtered.length) {
      container.innerHTML = '<div class="empty">No audio files found in ./music_library (.flac, .wav, .m4a, .mp3).</div>';
      return;
    }

    container.innerHTML = "";
    filtered.forEach((item) => {
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `
        <div class="meta">
          <div class="title">${escapeHtml(item.title)}</div>
          <div class="sub">${escapeHtml(item.artist)} &middot; ${escapeHtml(item.duration)}</div>
        </div>
        <div class="actions">
          <button class="btn btn-primary btn-sm" type="button">Play</button>
          <button class="btn btn-sm" type="button">+ Queue</button>
        </div>
      `;
      const [playBtn, queueBtn] = card.querySelectorAll("button");
      playBtn.onclick = () => sendCmd({ action: "play_now", track: item });
      queueBtn.onclick = () => sendCmd({ action: "add_queue", track: item });
      container.appendChild(card);
    });
  }

  async function saveCurrentTrack() {
    const btn = document.getElementById("btnSaveTrack");
    if (!btn || btn.disabled) return;
    btn.disabled = true;
    btn.innerHTML = "&#128190; Saving...";
    try {
      const res = await fetch("/api/save_current", { method: "POST" });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showToast(data.detail || "Save failed");
        btn.disabled = false;
        btn.innerHTML = "&#128190; Save";
        return;
      }
      if (lastState) savedVersionId = lastState.track_version_id;
      btn.classList.add("saved");
      btn.innerHTML = "&#10003; Saved";
      showToast(data.message || "Saved to local music library");
      if (libraryTracks.length > 0 && !data.already_exists) {
        loadLibrary();
      }
    } catch (err) {
      showToast("Connection error while saving");
      btn.disabled = false;
      btn.innerHTML = "&#128190; Save";
    }
  }

  function renderState(state) {
    lastState = state;
    const badge = document.getElementById("dockStatusBadge");
    const serverPill = document.getElementById("serverHealthPill");
    const npLabel = document.getElementById("npLabel");

    if (serverPill) {
      serverPill.classList.remove("warn", "offline");
      if (state.server_ready) {
        serverPill.innerHTML = "&#9679; Server Ready &middot; yt-dlp + WAV";
      } else if (state.ffmpeg_ok && !state.yt_dlp_ok) {
        serverPill.classList.add("warn");
        serverPill.innerHTML = "&#9650; yt-dlp Missing (Local Only)";
      } else {
        serverPill.classList.add("offline");
        serverPill.innerHTML = "&#10005; ffmpeg Missing";
      }
    }
    const npTitle = document.getElementById("npTitle");
    const npArtist = document.getElementById("npArtist");
    const btnPlayPause = document.getElementById("btnPlayPause");
    const btnRepeatOne = document.getElementById("btnRepeatOne");
    const btnSaveTrack = document.getElementById("btnSaveTrack");
    const seekRow = document.getElementById("seekRow");
    const seekSlider = document.getElementById("seekSlider");
    const timeCurrent = document.getElementById("timeCurrent");
    const timeDuration = document.getElementById("timeDuration");

    if (seekRow && seekSlider) {
      const canSeek = (
        state.current_track
        && state.stream_mode === "WAV"
        && (state.status === "playing" || state.status === "paused")
        && typeof state.duration === "number"
        && state.duration > 0
      );
      if (canSeek) {
        seekRow.style.display = "flex";
        seekSlider.disabled = false;
        if (timeDuration) timeDuration.textContent = formatTime(state.duration);
        if (!isDragging && Date.now() >= seekLockUntil) {
          seekSlider.max = String(state.duration);
          const pos = Math.min(Math.max(0, state.current_time || 0), state.duration);
          seekSlider.value = String(pos);
          if (timeCurrent) timeCurrent.textContent = formatTime(pos);
        }
      } else {
        seekRow.style.display = "none";
        seekSlider.disabled = true;
      }
    }

    badge.textContent = state.status === "buffering" ? "BUFFERING" : (state.status || "idle").toUpperCase();
    const repeatTag = state.repeat_one ? " · REPEAT 1" : "";
    const modePillHtml = state.current_track
      ? (state.stream_mode === "MP3-320"
          ? '<span class="mode-pill mode-mp3">MP3 320k Stream</span>'
          : '<span class="mode-pill mode-wav">WAV 16/44.1</span>')
      : "";

    if (state.status === "playing") {
      npLabel.innerHTML = `NOW PLAYING${repeatTag}${modePillHtml}`;
    } else if (state.status === "buffering") {
      npLabel.innerHTML = `BUFFERING...${repeatTag}`;
    } else if (state.status === "error") {
      npLabel.innerHTML = `ERROR · ${escapeHtml(state.last_error || "Decode failed")}`;
    } else {
      npLabel.innerHTML = `${escapeHtml((state.status || "idle").toUpperCase())}${repeatTag}${modePillHtml}`;
    }

    if (btnSaveTrack) {
      const canSave = (
        state.current_track
        && state.current_track.source === "youtube"
        && state.stream_mode === "WAV"
        && (state.status === "playing" || state.status === "paused")
      );
      if (canSave) {
        btnSaveTrack.style.display = "inline-block";
        if (savedVersionId === state.track_version_id) {
          btnSaveTrack.classList.add("saved");
          btnSaveTrack.disabled = true;
          btnSaveTrack.innerHTML = "&#10003; Saved";
        } else {
          btnSaveTrack.classList.remove("saved");
          btnSaveTrack.disabled = false;
          btnSaveTrack.innerHTML = "&#128190; Save";
        }
      } else {
        btnSaveTrack.style.display = "none";
      }
    }

    if (btnRepeatOne) {
      btnRepeatOne.classList.toggle("btn-toggle-active", !!state.repeat_one);
      btnRepeatOne.innerHTML = state.repeat_one ? "&#128258; Repeat 1: ON" : "&#128258; Repeat 1";
    }

    if (state.current_track) {
      npTitle.textContent = state.current_track.title;
      npArtist.textContent = `${state.current_track.artist} · ${state.current_track.source.toUpperCase()}`;
    } else {
      npTitle.textContent = "Nothing playing";
      npArtist.textContent = "Select a track above";
    }
    btnPlayPause.textContent = state.status === "playing" ? "Pause" : (state.status === "error" ? "Retry" : "Play");

    const queue = state.queue || [];
    document.getElementById("queueHeader").textContent = `Up Next Queue (${queue.length})`;
    const qContainer = document.getElementById("queueList");

    if (!queue.length) {
      qContainer.innerHTML = '<div class="empty">Queue is empty.</div>';
      return;
    }

    qContainer.innerHTML = "";
    queue.forEach((item, idx) => {
      let nextBadge = "";
      if (idx === 0) {
        if (state.next_ready) {
          nextBadge = '<span class="q-pill q-ready">&#9889; Ready</span>';
        } else if (state.next_status === "buffering") {
          nextBadge = '<span class="q-pill q-buffering">&#9203; Buffering...</span>';
        } else if (state.next_status === "mp3_live") {
          nextBadge = '<span class="q-pill q-mp3">&#128251; MP3 320k Live</span>';
        }
      }
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `
        <div class="meta">
          <div class="title">${idx + 1}. ${escapeHtml(item.title)}${nextBadge}</div>
          <div class="sub">${escapeHtml(item.artist)} &middot; ${escapeHtml(item.duration || item.source.toUpperCase())}</div>
        </div>
        <div class="actions">
          <button class="btn btn-sm" type="button" title="Move Up" ${idx === 0 ? "disabled" : ""}>&#9650;</button>
          <button class="btn btn-sm" type="button" title="Move Down" ${idx === queue.length - 1 ? "disabled" : ""}>&#9660;</button>
          <button class="btn btn-sm" type="button" title="Remove">&#10005;</button>
        </div>
      `;
      const [upBtn, downBtn, delBtn] = card.querySelectorAll("button");
      upBtn.onclick = () => sendCmd({ action: "move_queue", index: idx, to_index: idx - 1 });
      downBtn.onclick = () => sendCmd({ action: "move_queue", index: idx, to_index: idx + 1 });
      delBtn.onclick = () => sendCmd({ action: "remove_queue", index: idx });
      qContainer.appendChild(card);
    });
  }

  async function syncState() {
    try {
      const res = await fetch("/api/state?_=" + Date.now(), { cache: "no-store" });
      if (res.ok) {
        const state = await res.json();
        renderState(state);
      }
    } catch (err) {
      document.getElementById("dockStatusBadge").textContent = "OFFLINE";
      const serverPill = document.getElementById("serverHealthPill");
      if (serverPill) {
        serverPill.classList.remove("warn");
        serverPill.classList.add("offline");
        serverPill.innerHTML = "&#10005; Server Offline";
      }
    }
  }

  setInterval(syncState, 2000);
  syncState();
  loadVibeRecs();
</script>
</body>
</html>
"""


@app.get("/player", response_class=HTMLResponse)
async def player_page() -> HTMLResponse:
    return HTMLResponse(content=PLAYER_HTML, headers=NO_CACHE_HEADERS)


@app.get("/remote", response_class=HTMLResponse)
async def remote_page() -> HTMLResponse:
    return HTMLResponse(content=REMOTE_HTML, headers=NO_CACHE_HEADERS)


@app.get("/", response_class=HTMLResponse)
async def root_redirect() -> HTMLResponse:
    return HTMLResponse(content=REMOTE_HTML, headers=NO_CACHE_HEADERS)


# ---------------------------------------------------------------------------
# Startup Checks & LAN IP Discovery
# ---------------------------------------------------------------------------
def detect_lan_ip() -> str:
    """Detect the host's active LAN IPv4 address without sending external traffic."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"
    finally:
        sock.close()


def run_preflight_checks() -> None:
    """Verify ffmpeg, yt-dlp, node, ensure music_library exists, and print LAN URLs."""
    MUSIC_LIBRARY_DIR.mkdir(parents=True, exist_ok=True)
    ffmpeg_path = shutil.which("ffmpeg")
    yt_dlp_path = shutil.which("yt-dlp")
    node_path = shutil.which("node")
    lan_ip = detect_lan_ip()

    print("=" * 68)
    print("  LUMEI SOUND DECK — 30-PIN WI-FI DOCK STREAMER (iOS 7.1.2+)")
    print("=" * 68)
    print(f"  [ffmpeg]        : {'OK -> ' + ffmpeg_path if ffmpeg_path else 'MISSING! Install ffmpeg and add to PATH.'}")
    print(f"  [yt-dlp]        : {'OK -> ' + yt_dlp_path if yt_dlp_path else 'MISSING! Run: pip install -U yt-dlp'}")
    print(f"  [node]          : {'OK -> ' + node_path if node_path else 'OPTIONAL (Recommended for yt-dlp 2026+ YouTube extraction)'}")
    print(f"  [music_library] : {MUSIC_LIBRARY_DIR.resolve()}")
    print("-" * 68)
    print(f"  Player URL (iPhone 4s / iOS 7.1.2): http://{lan_ip}:{PORT}/player")
    print(f"  Remote URL (Main Smartphone)      : http://{lan_ip}:{PORT}/remote")
    print("=" * 68)

    if not ffmpeg_path:
        logger.error("ffmpeg is required for audio transcoding. Install ffmpeg before streaming.")
    if not yt_dlp_path:
        logger.warning("yt-dlp is missing. YouTube search/streaming will be unavailable until installed.")


if __name__ == "__main__":
    run_preflight_checks()
    uvicorn.run(app, host=HOST, port=PORT, log_level="info")
