#!/usr/bin/env python3
"""
30-Pin Wi-Fi Dock Streamer (Legacy iOS Audio Bridge)
Single-file FastAPI server providing:
  - GET  /player              : Strict ES5 + Legacy CSS audio receiver for iOS 7.1.2 Safari
  - GET  /remote              : Modern Responsive Dark UI remote control
  - GET  /api/state           : Current playback state, queue, and track_version_id (no-cache)
  - POST /api/command         : Playback & queue control commands
  - GET  /api/search          : YouTube search (ytsearch8:) or direct URL inspection via yt-dlp
  - GET  /api/library         : Local lossless audio scanner (MUSIC_LIBRARY_DIR)
  - GET  /stream/current.wav  : Finite 16-bit/44.1kHz WAV PCM stream with HTTP 206 Partial Content
  - GET  /stream/hls/{sid}/*  : Apple Native HLS v3 (AAC 256kbps MPEG-TS) for >600MB & Live Streams
  - GET  /stream/silence.wav  : Minimal silent WAV for iOS 7 Safari audio-gesture unlock
"""

from __future__ import annotations

import asyncio
import atexit
import ctypes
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
SUPPORTED_AUDIO_EXTENSIONS = {".flac", ".wav", ".m4a", ".opus", ".mp3"}
LOCAL_FORMAT_PRIORITY = {".flac": 0, ".wav": 1, ".m4a": 2, ".opus": 3, ".mp3": 4}
ENABLE_LOCAL_CACHE_LOOKUP = os.environ.get("ENABLE_LOCAL_CACHE_LOOKUP", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
STREAM_CHUNK_SIZE = 32768  # 32 KB buffer for subprocess pipes
WAV_BYTES_PER_SEC = 176400  # 16-bit (2 bytes) * 2 channels * 44100 Hz
WAV_SIZE_THRESHOLD_BYTES = 600 * 1_000_000  # 600 MB (~56.7 minutes) -> > 600 MB uses HLS-AAC stream
MP3_BITRATE = "320k"
def _env_int(name: str, default: int, minimum: int = 0) -> int:
    try:
        return max(minimum, int(os.environ.get(name, str(default))))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float, minimum: float = 0.0) -> float:
    try:
        return max(minimum, float(os.environ.get(name, str(default))))
    except (TypeError, ValueError):
        return default


MAX_PREBUFFER_TRACKS = _env_int("MAX_PREBUFFER_TRACKS", 3, minimum=1)  # Rolling background pre-buffer depth
MAX_PREBUFFER_BYTES = 1_500_000_000  # 1.5 GB total safety cap for queued pre-buffered WAVs
PREBUFFER_YOUTUBE_DELAY_SEC = _env_float("PREBUFFER_YOUTUBE_DELAY_SEC", 10.0, minimum=0.0)  # Pacing gap between YT bg fetches
PREBUFFER_YOUTUBE_JITTER_SEC = 2.5  # Random extra jitter (0..2.5s) to avoid burst patterns
PREBUFFER_MAX_RETRIES = _env_int("PREBUFFER_MAX_RETRIES", 3, minimum=0)  # Background retries before marking failed
PREBUFFER_BOT_BACKOFF_SECS = (30.0, 90.0, 180.0)
PREBUFFER_TRANSIENT_BACKOFF_SECS = (5.0, 15.0, 30.0)
OFFLINE_AUTOCLEAR_SEC = 180.0  # Auto-clear queue & Temp (keep silence.wav only) if all clients offline >= 3 min


def _build_silent_wav_bytes(duration_ms: int = 2000) -> bytes:
    """Build a valid 16-bit / 44.1kHz stereo PCM silent WAV for iOS 7 audio unlock & buffering keep-alive."""
    buf = io.BytesIO()
    num_frames = int(44100 * (duration_ms / 1000.0))
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(2)
        wf.setsampwidth(2)  # 16-bit PCM
        wf.setframerate(44100)
        wf.writeframes(b"\x00" * (num_frames * 4))
    return buf.getvalue()


SILENT_WAV_BYTES = _build_silent_wav_bytes(2000)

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


def _normalize_match_text(text: str) -> str:
    """Normalize track title/filename stem for high-precision local cache matching."""
    if not text:
        return ""
    cleaned = re.sub(r'[\-_\|/\\()\[\]{}~·,.:;!\?"\'`]+', " ", text.lower())
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def find_local_cached_audio(title: str, artist: str = "") -> tuple[Optional[str], Optional[str]]:
    """
    Search MUSIC_LIBRARY_DIR for an already-cached local audio file matching a YouTube track.
    Returns (relative_posix_path, format_upper) or (None, None). Zero false positives; prefers lossless.
    """
    if not ENABLE_LOCAL_CACHE_LOOKUP or not title or not MUSIC_LIBRARY_DIR.exists():
        return None, None

    norm_title = _normalize_match_text(title)
    if len(norm_title) < 4:
        return None, None

    artist_clean = (artist or "").strip()
    if artist_clean.lower() in ("youtube", "dj lumei", "unknown artist", "local lossless"):
        artist_clean = ""
    norm_artist = _normalize_match_text(artist_clean)

    exact_targets = {norm_title}
    if norm_artist and norm_artist not in norm_title:
        exact_targets.add(f"{norm_title} {norm_artist}")
        exact_targets.add(f"{norm_artist} {norm_title}")

    title_tokens = [w for w in norm_title.split() if len(w) >= 2]
    allow_token_tier = len(title_tokens) >= 3 and len(norm_title) >= 12

    library_root = MUSIC_LIBRARY_DIR.resolve()
    candidates: List[tuple[int, Path, str, List[str]]] = []
    try:
        for path in library_root.rglob("*"):
            if not path.is_file():
                continue
            ext = path.suffix.lower()
            if ext not in SUPPORTED_AUDIO_EXTENSIONS:
                continue
            try:
                if path.stat().st_size < 100_000:
                    continue
            except OSError:
                continue
            norm_stem = _normalize_match_text(path.stem)
            if len(norm_stem) < 4:
                continue
            stem_tokens = [w for w in norm_stem.split() if len(w) >= 2]
            candidates.append((LOCAL_FORMAT_PRIORITY.get(ext, 99), path, norm_stem, stem_tokens))
    except OSError as exc:
        logger.warning("Local cache scan skipped: %s", exc)
        return None, None

    if not candidates:
        return None, None

    candidates.sort(key=lambda item: (item[0], item[1].name.lower()))

    # Tier 1: Exact normalized match (handles One-Tap Save "<title> - <artist>.wav" & lumei_dj "<title>.opus")
    for _prio, path, norm_stem, _stem_tokens in candidates:
        if norm_stem in exact_targets:
            return path.relative_to(library_root).as_posix(), path.suffix.lstrip(".").upper()

    # Tier 2: High-confidence token subset match (all title tokens in stem + >=70% length/token overlap)
    if allow_token_tier:
        for _prio, path, norm_stem, stem_tokens in candidates:
            if len(stem_tokens) < 3:
                continue
            if all(tok in stem_tokens for tok in title_tokens):
                overlap_ratio = len(title_tokens) / float(max(len(stem_tokens), 1))
                if overlap_ratio >= 0.70:
                    return path.relative_to(library_root).as_posix(), path.suffix.lstrip(".").upper()

    return None, None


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


def _cleanup_old_wav_files(
    keep_paths: Optional[set] = None,
    keep_prefixes: Optional[set] = None,
) -> None:
    """Clean Temp cache safely without ever deleting silence.wav or in-flight job files."""
    if not TEMP_WAV_DIR.exists():
        return
    keep_resolved = {SILENCE_WAV_PATH.resolve()}
    for p in (keep_paths or set()):
        if p is not None:
            try:
                keep_resolved.add(p.resolve())
            except OSError:
                pass
    active_prefixes = tuple(p for p in (keep_prefixes or set()) if p)

    for entry in list(TEMP_WAV_DIR.iterdir()):
        try:
            resolved = entry.resolve()
        except OSError:
            continue
        if resolved in keep_resolved:
            continue
        if active_prefixes and entry.name.startswith(active_prefixes):
            continue
        if entry.is_dir():
            if entry.name.startswith("hls_"):
                shutil.rmtree(entry, ignore_errors=True)
            continue
        if entry.name.startswith(("current_", "next_", "queued_", "track_", "raw_")):
            _safe_unlink(entry)


def _yt_dlp_base_args(yt_dlp_bin: str) -> List[str]:
    """Build yt-dlp base command including Node.js runtime if available (required by yt-dlp 2026+)."""
    cmd = [yt_dlp_bin]
    if shutil.which("node"):
        cmd.extend(["--js-runtimes", "node"])
    return cmd


def _classify_yt_error(exc: Optional[Exception]) -> tuple[str, str]:
    """Classify yt-dlp/ffmpeg error into (category, concise_user_reason)."""
    msg = str(exc or "").lower()
    bot_markers = (
        "sign in to confirm",
        "not a bot",
        "too many requests",
        "http error 429",
        "rate-limit",
        "rate limit",
        "try again later",
    )
    if any(m in msg for m in bot_markers) or re.search(r"\b429\b", msg):
        return ("bot_check", "YouTube rate-limit / bot check")
    if "video unavailable" in msg or "private video" in msg or "this video is unavailable" in msg:
        return ("unavailable", "Video unavailable")
    if "timed out" in msg or "timeout" in msg or "connection" in msg or "network" in msg:
        return ("network", "Network timeout")
    return ("transient", "Temporary decode error")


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
        return {"stream_mode": "HLS-AAC", "duration_sec": None, "is_live": True, "estimated_wav_bytes": None}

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
            mode = "HLS-AAC" if est_bytes > WAV_SIZE_THRESHOLD_BYTES else "WAV"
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
            return {"stream_mode": "HLS-AAC", "duration_sec": duration_sec, "is_live": True, "estimated_wav_bytes": None}

        est_bytes = int(duration_sec * WAV_BYTES_PER_SEC)
        mode = "HLS-AAC" if est_bytes > WAV_SIZE_THRESHOLD_BYTES else "WAV"
        return {"stream_mode": mode, "duration_sec": duration_sec, "is_live": False, "estimated_wav_bytes": est_bytes}

    return {"stream_mode": "WAV", "duration_sec": duration_sec, "is_live": False, "estimated_wav_bytes": None}


class HlsStreamJob:
    """
    Apple Native HLS (v3 MPEG-TS + AAC 256kbps) streamer for >600MB tracks & 24/7 Live Streams.
    100% natively supported by iOS 7.1.2 Safari AppleCoreMedia without HTTP 206 rejection!
    """

    def __init__(self, session_id: str, track: Dict[str, Any], is_live: bool = False) -> None:
        self.session_id = session_id
        self.track = track
        self.is_live = is_live
        self.hls_dir = TEMP_WAV_DIR / f"hls_{session_id}"
        self.playlist_path = self.hls_dir / "index.m3u8"
        self._yt_err_path = self.hls_dir / "yt_stderr.log"
        self._ff_err_path = self.hls_dir / "ff_stderr.log"
        self._yt_err_fp: Optional[Any] = None
        self._ff_err_fp: Optional[Any] = None
        self.yt_proc: Optional[subprocess.Popen] = None
        self.ffmpeg_proc: Optional[subprocess.Popen] = None
        self._closed = False
        self._lock = threading.Lock()

    def is_closed(self) -> bool:
        with self._lock:
            return self._closed

    def _close_log_files(self) -> None:
        for attr in ("_ff_err_fp", "_yt_err_fp"):
            fp = getattr(self, attr, None)
            setattr(self, attr, None)
            if fp is not None:
                try:
                    fp.close()
                except OSError:
                    pass

    def _read_stderr_tail(self, path: Path, max_chars: int = 300) -> str:
        try:
            if path.is_file():
                text = path.read_text(encoding="utf-8", errors="replace").strip()
                return text[-max_chars:]
        except OSError:
            pass
        return ""

    def start(self) -> None:
        ffmpeg_bin = shutil.which("ffmpeg")
        if not ffmpeg_bin:
            raise RuntimeError("ffmpeg is not installed or not in PATH.")

        self.hls_dir.mkdir(parents=True, exist_ok=True)
        popen_extra = _popen_group_kwargs()
        source = self.track["source"]
        target = self.track["target"]
        seg_pattern = str(self.hls_dir / "seg_%05d.ts")

        hls_output_args = [
            "-vn",
            "-c:a",
            "aac",
            "-b:a",
            "256k",
            "-ar",
            "44100",
            "-ac",
            "2",
            "-f",
            "hls",
            "-hls_time",
            "4",
        ]
        if self.is_live:
            hls_output_args.extend(["-hls_list_size", "8", "-hls_flags", "delete_segments+temp_file"])
        else:
            hls_output_args.extend(["-hls_playlist_type", "event", "-hls_flags", "temp_file"])
        hls_output_args.extend(["-hls_segment_filename", seg_pattern, str(self.playlist_path)])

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
            ] + hls_output_args
            ff_err_fp = open(self._ff_err_path, "wb")
            ff_proc = subprocess.Popen(
                ffmpeg_cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=ff_err_fp,
                **popen_extra,
            )
            with self._lock:
                if self._closed:
                    kill_process_tree(ff_proc)
                    ff_err_fp.close()
                    return
                self._ff_err_fp = ff_err_fp
                self.ffmpeg_proc = ff_proc
            logger.info("Started HLS-AAC (local): %s (PID %s)", audio_path.name, ff_proc.pid)

        elif source == "youtube":
            yt_dlp_bin = shutil.which("yt-dlp")
            if not yt_dlp_bin:
                raise RuntimeError("yt-dlp is not installed or not in PATH.")
            safe_url = validate_youtube_url(target)

            # Prefer WebM/Opus (always streamable over pipe:0 with header at start of file!)
            # --no-progress + file-backed stderr eliminates Windows 4KB pipe deadlock on long mixes!
            yt_cmd = _yt_dlp_base_args(yt_dlp_bin) + [
                "-f",
                "bestaudio[ext=webm]/bestaudio/best",
                "--no-playlist",
                "--no-part",
                "--no-progress",
                "--retries",
                "10",
                "--fragment-retries",
                "10",
                "--socket-timeout",
                "20",
                "--no-warnings",
                "-o",
                "-",
                "--",
                safe_url,
            ]
            yt_err_fp = open(self._yt_err_path, "wb")
            ff_err_fp = open(self._ff_err_path, "wb")
            try:
                yt_proc = subprocess.Popen(
                    yt_cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=yt_err_fp,
                    bufsize=STREAM_CHUNK_SIZE,
                    **popen_extra,
                )
                ffmpeg_cmd = [
                    ffmpeg_bin,
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    "pipe:0",
                ] + hls_output_args
                ff_proc = subprocess.Popen(
                    ffmpeg_cmd,
                    stdin=yt_proc.stdout,
                    stdout=subprocess.DEVNULL,
                    stderr=ff_err_fp,
                    **popen_extra,
                )
                if yt_proc.stdout is not None:
                    yt_proc.stdout.close()
            except Exception:
                yt_err_fp.close()
                ff_err_fp.close()
                raise
            with self._lock:
                if self._closed:
                    kill_process_tree(ff_proc)
                    kill_process_tree(yt_proc)
                    yt_err_fp.close()
                    ff_err_fp.close()
                    return
                self._yt_err_fp = yt_err_fp
                self._ff_err_fp = ff_err_fp
                self.yt_proc = yt_proc
                self.ffmpeg_proc = ff_proc
            logger.info(
                "Started HLS-AAC (YouTube, live=%s): %s (yt-dlp PID %s -> ffmpeg PID %s)",
                self.is_live,
                self.track["title"],
                yt_proc.pid,
                ff_proc.pid,
            )
        else:
            raise ValueError(f"Unsupported track source: {source}")

    def wait_until_ready(self, timeout: float = 25.0) -> bool:
        """Wait until index.m3u8 and the first .ts segment are written and non-empty."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.is_closed():
                return False
            if self.playlist_path.is_file():
                try:
                    m3u8_txt = self.playlist_path.read_text(encoding="utf-8", errors="ignore")
                    if "seg_" in m3u8_txt:
                        segs = [s for s in self.hls_dir.glob("seg_*.ts") if s.is_file() and s.stat().st_size > 0]
                        if segs:
                            return True
                except OSError:
                    pass
            with self._lock:
                ff_p = self.ffmpeg_proc
            if ff_p is not None and ff_p.poll() is not None:
                yt_err = self._read_stderr_tail(self._yt_err_path)
                ff_err = self._read_stderr_tail(self._ff_err_path)
                detail = (yt_err or ff_err or "ffmpeg exited before producing HLS segments")[-300:]
                raise RuntimeError(f"HLS stream failed: {detail}")
            time.sleep(0.15)
        raise RuntimeError("HLS stream timed out waiting for first audio segment.")

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            ff_p = self.ffmpeg_proc
            yt_p = self.yt_proc
            self.ffmpeg_proc = None
            self.yt_proc = None
        kill_process_tree(ff_p)
        kill_process_tree(yt_p)
        self._close_log_files()
        shutil.rmtree(self.hls_dir, ignore_errors=True)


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
        self._player_last_seen: Optional[float] = None
        self._player_armed: bool = False
        self._remote_last_seen: Optional[float] = None
        self._any_client_ever_seen: bool = False

        # Current track workers / buffers
        self._render_seq: int = 0
        self._active_job: Optional[WavRenderJob] = None
        self._ready_wav_path: Optional[Path] = None
        self._active_hls: Optional[HlsStreamJob] = None
        self._live_mp3_pipeline: Optional[LiveMp3Pipeline] = None

        # Rolling multi-track sequential queue pre-buffer state (up to MAX_PREBUFFER_TRACKS)
        self._prebuffer_seq: int = 0
        self._prebuffer_wavs: Dict[str, Path] = {}
        self._prebuffer_modes: Dict[str, str] = {}  # track_id -> "buffering" | "ready" | "mp3_live" | "retrying" | "failed"
        self._prebuffer_retry_counts: Dict[str, int] = {}
        self._prebuffer_next_retry_at: Dict[str, float] = {}
        self._prebuffer_errors: Dict[str, str] = {}
        self._prebuffer_manual_retry_ids: set[str] = set()
        self._prebuffer_track_events: Dict[str, threading.Event] = {}
        self._prebuffer_active_track_id: Optional[str] = None
        self._prebuffer_active_job: Optional[WavRenderJob] = None
        self._prebuffer_worker_alive: bool = False
        self._prebuffer_wakeup = threading.Event()
        self._last_yt_bg_attempt_at: float = 0.0
        self._next_yt_delay_sec: float = PREBUFFER_YOUTUBE_DELAY_SEC
        self._yt_bg_cooldown_until: float = 0.0

        # Layer 3: Server-Side WAV Precision Duration Watchdog (pause-aware)
        self._track_duration_sec: float = 0.0
        self._playback_started_at: Optional[float] = None
        self._stream_first_fetched: bool = False
        self._paused_at: Optional[float] = None
        self._paused_total_sec: float = 0.0
        self._watchdog_stop = threading.Event()
        self._watchdog_thread: Optional[threading.Thread] = None

    def _clear_prebuffer_track_meta_locked(self, track_id: str) -> None:
        self._prebuffer_modes.pop(track_id, None)
        self._prebuffer_retry_counts.pop(track_id, None)
        self._prebuffer_next_retry_at.pop(track_id, None)
        self._prebuffer_errors.pop(track_id, None)
        self._prebuffer_manual_retry_ids.discard(track_id)

    def _compute_next_yt_delay(self) -> float:
        if PREBUFFER_YOUTUBE_DELAY_SEC <= 0:
            return 0.0
        return PREBUFFER_YOUTUBE_DELAY_SEC + random.uniform(0.0, PREBUFFER_YOUTUBE_JITTER_SEC)

    def _get_track_buffer_status_locked(self, track_id: str) -> str:
        wav_path = self._prebuffer_wavs.get(track_id)
        if wav_path is not None and wav_path.is_file():
            return "ready"
        mode = self._prebuffer_modes.get(track_id)
        if mode == "buffering" and self._prebuffer_active_track_id == track_id:
            return "buffering"
        if mode == "mp3_live":
            return "mp3_live"
        if mode == "retrying":
            return "retrying"
        if mode == "failed":
            return "failed"
        return "queued"

    def get_state(self) -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            enriched_queue: List[Dict[str, Any]] = []
            prebuffered_count = 0
            retrying_count = 0
            failed_count = 0
            for item in self.queue:
                tid = item["id"]
                bstat = self._get_track_buffer_status_locked(tid)
                if bstat == "ready":
                    prebuffered_count += 1
                elif bstat == "retrying":
                    retrying_count += 1
                elif bstat == "failed":
                    failed_count += 1
                retry_count = self._prebuffer_retry_counts.get(tid, 0)
                next_retry_at = self._prebuffer_next_retry_at.get(tid)
                retry_in_sec = max(0, int(math.ceil(next_retry_at - now))) if (bstat == "retrying" and next_retry_at) else 0
                enriched_queue.append(
                    {
                        **item,
                        "buffer_status": bstat,
                        "retry_count": retry_count,
                        "max_retries": PREBUFFER_MAX_RETRIES,
                        "retry_in_sec": retry_in_sec,
                        "buffer_error": self._prebuffer_errors.get(tid, ""),
                    }
                )

            head_status = enriched_queue[0]["buffer_status"] if enriched_queue else "idle"
            next_ready = head_status == "ready"
            next_status = head_status if head_status in ("ready", "buffering", "mp3_live", "retrying", "failed") else "idle"
            player_online = bool(
                self._player_last_seen is not None and (now - self._player_last_seen) <= 7.0
            )
            player_armed = bool(player_online and self._player_armed)
            return {
                "current_track": self.current_track,
                "status": self.status,
                "is_playing": self.status == "playing",
                "stream_mode": self.stream_mode if self.current_track else "",
                "stream_url": self.stream_url if (self.current_track and self.status in ("playing", "paused")) else "",
                "next_ready": next_ready,
                "next_status": next_status,
                "prebuffered_count": prebuffered_count,
                "retrying_count": retrying_count,
                "failed_count": failed_count,
                "max_prebuffer_tracks": MAX_PREBUFFER_TRACKS,
                "repeat_one": self.repeat_one,
                "last_error": self.last_error,
                "queue": enriched_queue,
                "queue_length": len(enriched_queue),
                "track_version_id": self.track_version_id,
                "current_time": round(self.current_time, 2),
                "duration": round(self.duration, 2),
                "seek_target": round(self.seek_target, 2) if self.seek_target is not None else None,
                "seek_id": self.seek_id,
                "server_ready": bool(self._ffmpeg_ok and self._yt_dlp_ok),
                "ffmpeg_ok": self._ffmpeg_ok,
                "yt_dlp_ok": self._yt_dlp_ok,
                "player_online": player_online,
                "player_armed": player_armed,
                "updated_at": int(self.updated_at * 1000),
            }

    def record_player_heartbeat(self, armed: bool = False) -> None:
        with self._lock:
            self._player_last_seen = time.time()
            self._player_armed = bool(armed)
            self._any_client_ever_seen = True

    def record_remote_heartbeat(self) -> None:
        with self._lock:
            self._remote_last_seen = time.time()
            self._any_client_ever_seen = True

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
            offline_autoclear = False
            with self._lock:
                now = time.time()
                if (
                    self.status == "playing"
                    and self.stream_mode == "WAV"
                    and self._track_duration_sec > 1.0
                    and self._playback_started_at is not None
                ):
                    elapsed_val = (now - self._playback_started_at) - self._paused_total_sec
                    dur_val = self._track_duration_sec
                    # 3.0s grace window so iPhone 4s Layers 1 & 2 get first crack at 0.0s–1.5s
                    if elapsed_val >= dur_val + 3.0:
                        trigger_ver = self.track_version_id

                if self._any_client_ever_seen and (self.current_track is not None or self.queue or self._prebuffer_wavs):
                    seen_times = [t for t in (self._player_last_seen, self._remote_last_seen) if t is not None]
                    if seen_times and (now - max(seen_times)) >= OFFLINE_AUTOCLEAR_SEC:
                        offline_autoclear = True

            if offline_autoclear:
                logger.info(
                    "All clients offline for >= %.0fs — clearing queue and cleaning Temp cache to silence.wav only.",
                    OFFLINE_AUTOCLEAR_SEC,
                )
                self.clear_all_to_silence()
                continue

            if trigger_ver is not None:
                logger.info(
                    "Layer-3 Server WAV Watchdog auto-advancing (ver=%s, elapsed=%.1fs / dur=%.1fs)",
                    trigger_ver,
                    elapsed_val,
                    dur_val,
                )
                self.handle_track_ended(trigger_ver)

    def _keep_entries_locked(self) -> tuple:
        """Return (keep_paths, keep_prefixes) covering every active & pre-buffered file safely."""
        keep_paths = {SILENCE_WAV_PATH}
        keep_prefixes = set()
        if self._ready_wav_path is not None:
            keep_paths.add(self._ready_wav_path)
        for p in self._prebuffer_wavs.values():
            if p is not None:
                keep_paths.add(p)
        if self._active_hls is not None:
            keep_paths.add(self._active_hls.hls_dir)
        for job in (self._active_job, self._prebuffer_active_job):
            if job is not None:
                keep_paths.add(job.output_path)
                keep_paths.add(job.part_path)
                keep_prefixes.add(job.raw_prefix)
        return keep_paths, keep_prefixes

    def _cleanup_safe(self) -> None:
        with self._lock:
            keep_paths, keep_prefixes = self._keep_entries_locked()
        _cleanup_old_wav_files(keep_paths=keep_paths, keep_prefixes=keep_prefixes)

    def get_active_hls(self, session_id: str) -> Optional[HlsStreamJob]:
        with self._lock:
            if self._active_hls is not None and self._active_hls.session_id == session_id:
                return self._active_hls
            return None

    def kill_active_hls(self) -> None:
        with self._lock:
            hls = self._active_hls
            self._active_hls = None
        if hls is not None:
            hls.close()

    def _make_track_dict(self, payload: TrackPayload) -> Dict[str, Any]:
        title = payload.title.strip()
        artist = payload.artist.strip() or ("YouTube" if payload.source == "youtube" else "Local Lossless")
        source = payload.source
        target = payload.target.strip()
        duration = payload.duration.strip()
        cache_hit = False
        cached_format = ""

        if source == "local":
            resolve_local_audio_path(target)
        else:
            validate_youtube_url(target)
            cached_rel, cached_ext = find_local_cached_audio(title, artist)
            if cached_rel is not None:
                logger.info(
                    "Local Cache Hit (0 YouTube requests): '%s' -> %s (%s)",
                    title,
                    cached_rel,
                    cached_ext,
                )
                source = "local"
                target = cached_rel
                cache_hit = True
                cached_format = cached_ext or ""

        track_dict: Dict[str, Any] = {
            "id": uuid.uuid4().hex[:10],
            "title": title,
            "artist": artist,
            "source": source,
            "target": target,
            "duration": duration,
        }
        if cache_hit:
            track_dict["cache_hit"] = True
            track_dict["cached_format"] = cached_format
        return track_dict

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
        """Cancel all background queue pre-buffering and delete queued temp WAV files."""
        with self._lock:
            self._prebuffer_seq += 1
            job = self._prebuffer_active_job
            self._prebuffer_active_job = None
            self._prebuffer_active_track_id = None
            old_paths = list(self._prebuffer_wavs.values())
            self._prebuffer_wavs.clear()
            self._prebuffer_modes.clear()
            self._prebuffer_retry_counts.clear()
            self._prebuffer_next_retry_at.clear()
            self._prebuffer_errors.clear()
            self._prebuffer_manual_retry_ids.clear()
            self._yt_bg_cooldown_until = 0.0
            events = list(self._prebuffer_track_events.values())
            self._prebuffer_track_events.clear()
        self._prebuffer_wakeup.set()
        for ev in events:
            ev.set()
        if job is not None:
            job.cancel()
        for path in old_paths:
            _safe_unlink(path)

    def _prune_prebuffer_cache(self) -> None:
        """Drop pre-buffered WAV files for tracks no longer in the queue (except active current handoff)."""
        to_unlink: List[Path] = []
        job_to_cancel: Optional[WavRenderJob] = None
        event_to_release: Optional[threading.Event] = None
        with self._lock:
            valid_ids = {t["id"] for t in self.queue}
            if self.current_track is not None and self.status == "buffering":
                valid_ids.add(self.current_track["id"])

            stale_ids = [tid for tid in list(self._prebuffer_wavs.keys()) if tid not in valid_ids]
            for tid in stale_ids:
                p = self._prebuffer_wavs.pop(tid, None)
                if p is not None:
                    to_unlink.append(p)
                self._clear_prebuffer_track_meta_locked(tid)

            stale_meta_ids = (
                set(self._prebuffer_modes.keys())
                | set(self._prebuffer_retry_counts.keys())
                | set(self._prebuffer_next_retry_at.keys())
                | set(self._prebuffer_errors.keys())
                | set(self._prebuffer_manual_retry_ids)
            ) - valid_ids
            for tid in stale_meta_ids:
                self._clear_prebuffer_track_meta_locked(tid)

            if self._prebuffer_active_track_id is not None and self._prebuffer_active_track_id not in valid_ids:
                self._prebuffer_seq += 1
                job_to_cancel = self._prebuffer_active_job
                self._prebuffer_active_job = None
                event_to_release = self._prebuffer_track_events.pop(self._prebuffer_active_track_id, None)
                self._prebuffer_active_track_id = None

        if event_to_release is not None:
            event_to_release.set()
        if job_to_cancel is not None:
            job_to_cancel.cancel()
        for p in to_unlink:
            _safe_unlink(p)

    def kill_active_stream(self) -> None:
        with self._lock:
            job = self._active_job
            self._active_job = None
        if job is not None:
            job.cancel()
        self.kill_active_hls()
        self.kill_live_mp3()

    def clear_all_to_silence(self) -> None:
        """Clear queue & playback state and wipe Temp cache down to silence.wav only."""
        self.kill_active_stream()
        self.cancel_next_prebuffer()
        with self._lock:
            self._render_seq += 1
            self.queue.clear()
            self.current_track = None
            self.status = "idle"
            self.stream_url = ""
            self.last_error = ""
            self._ready_wav_path = None
            self._reset_playback_timer_locked(None)
            self.track_version_id += 1
            self.updated_at = time.time()
        _cleanup_old_wav_files(keep_paths=None, keep_prefixes=None)

    def shutdown_all(self) -> None:
        self._watchdog_stop.set()
        self._prebuffer_wakeup.set()
        self.clear_all_to_silence()

    def _sync_next_prebuffer(self) -> None:
        """Ensure the rolling sequential queue pre-buffer worker is active and awake when needed."""
        self._prune_prebuffer_cache()
        with self._lock:
            if not self.queue or self.status not in ("playing", "paused"):
                self._prebuffer_wakeup.set()
                return
            if self._prebuffer_worker_alive:
                self._prebuffer_wakeup.set()
                return
            self._prebuffer_worker_alive = True
            self._prebuffer_wakeup.clear()

        threading.Thread(target=self._prebuffer_queue_worker, daemon=True).start()

    def _total_prebuffer_bytes_locked(self) -> int:
        total = 0
        for p in list(self._prebuffer_wavs.values()):
            if p is not None and p.is_file():
                try:
                    total += p.stat().st_size
                except OSError:
                    pass
        return total

    def _prebuffer_queue_worker(self) -> None:
        """Sequentially pre-buffer upcoming queue tracks with YouTube pacing, backoff, and global cooldown."""
        try:
            while not self._watchdog_stop.is_set():
                target_track: Optional[Dict[str, Any]] = None
                seq = 0
                ev: Optional[threading.Event] = None
                wait_for_sec: Optional[float] = None

                with self._lock:
                    if not self.queue or self.status not in ("playing", "paused"):
                        self._prebuffer_worker_alive = False
                        return
                    if self._total_prebuffer_bytes_locked() >= MAX_PREBUFFER_BYTES:
                        self._prebuffer_worker_alive = False
                        return

                    now = time.time()
                    earliest_wait: Optional[float] = None

                    for candidate in self.queue[:MAX_PREBUFFER_TRACKS]:
                        tid = candidate["id"]
                        existing_wav = self._prebuffer_wavs.get(tid)
                        if existing_wav is not None and existing_wav.is_file():
                            continue
                        mode = self._prebuffer_modes.get(tid)
                        if mode in ("mp3_live", "failed"):
                            continue

                        manual_retry = tid in self._prebuffer_manual_retry_ids

                        # Respect per-track backoff window unless user explicitly clicked Retry
                        if not manual_retry and mode == "retrying":
                            next_retry_at = self._prebuffer_next_retry_at.get(tid, 0.0)
                            if now < next_retry_at:
                                w = next_retry_at - now
                                earliest_wait = w if earliest_wait is None else min(earliest_wait, w)
                                continue

                        # Respect YouTube pacing delay & global bot-check cooldown for background fetches
                        if not manual_retry and candidate["source"] == "youtube":
                            pacing_ready_at = (
                                self._last_yt_bg_attempt_at + self._next_yt_delay_sec
                                if self._last_yt_bg_attempt_at > 0
                                else 0.0
                            )
                            yt_ready_at = max(self._yt_bg_cooldown_until, pacing_ready_at)
                            if now < yt_ready_at:
                                w = yt_ready_at - now
                                earliest_wait = w if earliest_wait is None else min(earliest_wait, w)
                                continue

                        target_track = dict(candidate)
                        self._prebuffer_manual_retry_ids.discard(tid)
                        self._prebuffer_seq += 1
                        seq = self._prebuffer_seq
                        self._prebuffer_active_track_id = tid
                        self._prebuffer_modes[tid] = "buffering"
                        ev = threading.Event()
                        self._prebuffer_track_events[tid] = ev
                        self.updated_at = now
                        break

                    if target_track is None:
                        if earliest_wait is not None:
                            self._prebuffer_wakeup.clear()
                            wait_for_sec = max(0.2, min(earliest_wait, 60.0))
                        else:
                            self._prebuffer_worker_alive = False
                            return

                if target_track is None:
                    if wait_for_sec is not None:
                        self._prebuffer_wakeup.wait(timeout=wait_for_sec)
                    continue

                tid = target_track["id"]
                is_youtube = target_track["source"] == "youtube"
                try:
                    probe: Optional[Dict[str, Any]] = None
                    last_exc: Optional[Exception] = None
                    ready_path: Optional[Path] = None
                    cancelled = False

                    try:
                        probe = probe_track_stream_mode(target_track)
                    except Exception as exc:
                        last_exc = exc

                    with self._lock:
                        still_needed = (
                            self._prebuffer_seq == seq
                            and (
                                any(t["id"] == tid for t in self.queue)
                                or (self.current_track is not None and self.current_track["id"] == tid)
                            )
                        )
                        if not still_needed:
                            continue

                    if probe is not None and probe["stream_mode"] != "WAV":
                        logger.info(
                            "[queue] Skipping WAV disk pre-buffer (%s stream): %s",
                            probe["stream_mode"],
                            target_track["title"],
                        )
                        with self._lock:
                            if self._prebuffer_seq == seq:
                                self._clear_prebuffer_track_meta_locked(tid)
                                self._prebuffer_modes[tid] = "mp3_live"
                                self.updated_at = time.time()
                        continue

                    if probe is not None:
                        attempt_no = self._prebuffer_retry_counts.get(tid, 0) + 1
                        out_path = TEMP_WAV_DIR / f"queued_{tid}_{seq}_{attempt_no}.wav"
                        job = WavRenderJob(job_id=seq, track=target_track, output_path=out_path, role="queue")
                        with self._lock:
                            still_needed = (
                                self._prebuffer_seq == seq
                                and (
                                    any(t["id"] == tid for t in self.queue)
                                    or (self.current_track is not None and self.current_track["id"] == tid)
                                )
                            )
                            if not still_needed:
                                job = None
                            else:
                                self._prebuffer_active_job = job

                        if job is not None:
                            try:
                                ready_path = job.run()
                            except Exception as exc:
                                last_exc = exc
                                cancelled = job.is_cancelled()
                                ready_path = None

                    finished_at = time.time()
                    with self._lock:
                        self._prebuffer_active_job = None
                        if is_youtube and not cancelled:
                            self._last_yt_bg_attempt_at = finished_at
                            self._next_yt_delay_sec = self._compute_next_yt_delay()

                        still_needed = (
                            self._prebuffer_seq == seq
                            and (
                                any(t["id"] == tid for t in self.queue)
                                or (self.current_track is not None and self.current_track["id"] == tid)
                            )
                        )
                        if ready_path is not None and ready_path.is_file() and still_needed:
                            self._prebuffer_wavs[tid] = ready_path
                            self._clear_prebuffer_track_meta_locked(tid)
                            self._prebuffer_modes[tid] = "ready"
                            if is_youtube:
                                self._yt_bg_cooldown_until = 0.0
                            self.updated_at = finished_at
                        else:
                            if ready_path is not None:
                                _safe_unlink(ready_path)
                            if self._prebuffer_seq == seq and still_needed and not cancelled and last_exc is not None:
                                err_cat, err_label = _classify_yt_error(last_exc)
                                retry_num = self._prebuffer_retry_counts.get(tid, 0) + 1
                                self._prebuffer_retry_counts[tid] = retry_num
                                self._prebuffer_errors[tid] = err_label

                                can_retry = (
                                    is_youtube
                                    and err_cat != "unavailable"
                                    and retry_num <= PREBUFFER_MAX_RETRIES
                                )
                                if can_retry:
                                    backoff_seq = (
                                        PREBUFFER_BOT_BACKOFF_SECS
                                        if err_cat == "bot_check"
                                        else PREBUFFER_TRANSIENT_BACKOFF_SECS
                                    )
                                    base_wait = backoff_seq[min(retry_num - 1, len(backoff_seq) - 1)]
                                    jitter = random.uniform(0.0, min(5.0, base_wait * 0.15)) if base_wait > 0 else 0.0
                                    wait_sec = base_wait + jitter
                                    self._prebuffer_next_retry_at[tid] = finished_at + wait_sec
                                    self._prebuffer_modes[tid] = "retrying"
                                    if err_cat == "bot_check":
                                        self._yt_bg_cooldown_until = max(
                                            self._yt_bg_cooldown_until,
                                            finished_at + wait_sec,
                                        )
                                    logger.warning(
                                        "[queue] Pre-buffer failed (%s) for '%s': %s — scheduling retry %d/%d in %.0fs",
                                        err_cat,
                                        target_track["title"],
                                        last_exc,
                                        retry_num,
                                        PREBUFFER_MAX_RETRIES,
                                        wait_sec,
                                    )
                                else:
                                    self._prebuffer_next_retry_at.pop(tid, None)
                                    self._prebuffer_modes[tid] = "failed"
                                    logger.warning(
                                        "[queue] Pre-buffer permanently failed (%s) for '%s' after %d attempt(s): %s",
                                        err_cat,
                                        target_track["title"],
                                        retry_num,
                                        last_exc,
                                    )
                                self.updated_at = finished_at

                    self._cleanup_safe()
                finally:
                    with self._lock:
                        if self._prebuffer_active_track_id == tid:
                            self._prebuffer_active_track_id = None
                            self._prebuffer_active_job = None
                        done_ev = self._prebuffer_track_events.pop(tid, None)
                    if done_ev is not None:
                        done_ev.set()
                    elif ev is not None:
                        ev.set()
        finally:
            with self._lock:
                self._prebuffer_worker_alive = False

    def _promote_wav_locked(self, track: Dict[str, Any], src_path: Path) -> Path:
        """Move a pre-buffered WAV into current_<id>_<seq>.wav and mark playing (caller holds lock)."""
        self._render_seq += 1
        seq = self._render_seq
        target_current = TEMP_WAV_DIR / f"current_{track['id']}_{seq}.wav"
        try:
            os.replace(src_path, target_current)
            promoted_path = target_current
        except OSError:
            promoted_path = src_path

        self.current_track = track
        self.stream_mode = "WAV"
        self.stream_url = "/stream/current.wav"
        self._ready_wav_path = promoted_path
        self.status = "playing"
        self.last_error = ""
        self.track_version_id += 1
        self._reset_playback_timer_locked(promoted_path)
        self.updated_at = time.time()
        return promoted_path

    def _activate_track(self, track: Dict[str, Any]) -> None:
        """Start playing a track — 0-second promotion if pre-buffered, or in-flight handoff if currently buffering!"""
        tid = track["id"]
        ready_src: Optional[Path] = None
        in_flight_event: Optional[threading.Event] = None

        with self._lock:
            cached = self._prebuffer_wavs.pop(tid, None)
            self._clear_prebuffer_track_meta_locked(tid)
            if cached is not None and cached.is_file():
                ready_src = cached
            elif self._prebuffer_active_track_id == tid:
                in_flight_event = self._prebuffer_track_events.get(tid)

        # Path 1: Already pre-buffered -> 0-second promotion!
        if ready_src is not None:
            self.kill_active_stream()
            with self._lock:
                promoted_path = self._promote_wav_locked(track, ready_src)
            logger.info("0-Second Promotion from Queue Pre-buffer: %s -> %s", track["title"], promoted_path.name)
            self._cleanup_safe()
            self._sync_next_prebuffer()
            return

        # Path 2/3: Kill previous current stream and enter buffering (adopting in-flight pre-buffer if active!)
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

        threading.Thread(
            target=self._prepare_current_worker,
            args=(seq, track, in_flight_event),
            daemon=True,
        ).start()

    def _prepare_current_worker(
        self,
        seq: int,
        track: Dict[str, Any],
        wait_event: Optional[threading.Event] = None,
    ) -> None:
        tid = track["id"]

        # In-flight handoff: if queue worker was already downloading this exact track, wait & adopt it!
        if wait_event is not None:
            logger.info("[current] Adopting in-flight pre-buffer for: %s", track["title"])
            while not wait_event.wait(0.15):
                with self._lock:
                    if self._render_seq != seq:
                        return
            with self._lock:
                if self._render_seq != seq:
                    return
                handed_off = self._prebuffer_wavs.pop(tid, None)
                self._clear_prebuffer_track_meta_locked(tid)
                if handed_off is not None and handed_off.is_file():
                    target_current = TEMP_WAV_DIR / f"current_{tid}_{seq}.wav"
                    try:
                        os.replace(handed_off, target_current)
                        final_path = target_current
                    except OSError:
                        final_path = handed_off
                    self._ready_wav_path = final_path
                    self._active_job = None
                    self.stream_mode = "WAV"
                    self.stream_url = "/stream/current.wav"
                    self.status = "playing"
                    self.last_error = ""
                    self.track_version_id += 1
                    self._reset_playback_timer_locked(final_path)
                    self.updated_at = time.time()
                    promoted = True
                else:
                    promoted = False
            if promoted:
                logger.info("In-Flight Handoff Complete: %s", track["title"])
                self._cleanup_safe()
                self._sync_next_prebuffer()
                return

        probe = probe_track_stream_mode(track)
        with self._lock:
            if self._render_seq != seq:
                return

        if probe["stream_mode"] == "HLS-AAC":
            est_mb = round((probe["estimated_wav_bytes"] or 0) / (1024 * 1024), 1)
            logger.info(
                "Auto-Fallback -> Apple Native HLS-AAC Stream: %s (live=%s, est_wav=%.1f MB)",
                track["title"],
                probe["is_live"],
                est_mb,
            )
            hls_job = HlsStreamJob(session_id=uuid.uuid4().hex[:12], track=track, is_live=bool(probe["is_live"]))
            with self._lock:
                if self._render_seq != seq:
                    hls_job.close()
                    return
                self._active_hls = hls_job

            try:
                hls_job.start()
                ready = hls_job.wait_until_ready(timeout=25.0)
                if not ready:
                    hls_job.close()
                    return
            except Exception as exc:
                hls_job.close()
                if hls_job.is_closed():
                    with self._lock:
                        if self._render_seq != seq:
                            return
                logger.error("Failed to start HLS stream for '%s': %s", track["title"], exc)
                with self._lock:
                    if self._render_seq == seq:
                        self.status = "error"
                        self.stream_url = ""
                        self.last_error = "Unable to start HLS stream (YouTube may be rate-limiting)."
                        if self._active_hls is hls_job:
                            self._active_hls = None
                        self.updated_at = time.time()
                return

            with self._lock:
                if self._render_seq != seq or hls_job.is_closed():
                    hls_job.close()
                    return
                if track["source"] == "youtube":
                    self._last_yt_bg_attempt_at = time.time()
                    self._next_yt_delay_sec = self._compute_next_yt_delay()
                self.stream_mode = "HLS-AAC"
                self.stream_url = f"/stream/hls/{hls_job.session_id}/index.m3u8"
                self._ready_wav_path = None
                self._reset_playback_timer_locked(None)
                if probe.get("duration_sec"):
                    self.duration = float(probe["duration_sec"])
                self.status = "playing"
                self.last_error = ""
                self.track_version_id += 1
                self.updated_at = time.time()
            self._cleanup_safe()
            self._sync_next_prebuffer()
            return

        # WAV render with transparent 1x auto-retry for transient YouTube hiccups (skip double-hammer on bot-check)
        max_attempts = 2 if track["source"] == "youtube" else 1
        ready_path: Optional[Path] = None
        last_exc: Optional[Exception] = None

        for attempt in range(1, max_attempts + 1):
            out_path = TEMP_WAV_DIR / f"current_{tid}_{seq}_{attempt}.wav"
            job = WavRenderJob(job_id=seq, track=track, output_path=out_path, role="current")
            with self._lock:
                if self._render_seq != seq:
                    return
                self._active_job = job

            try:
                ready_path = job.run()
                break
            except Exception as exc:
                last_exc = exc
                if job.is_cancelled():
                    return
                err_cat, _ = _classify_yt_error(exc)
                if err_cat in ("bot_check", "unavailable"):
                    break
                if attempt < max_attempts:
                    logger.warning(
                        "[current] WAV decode attempt %d/%d failed for '%s': %s — auto-retrying...",
                        attempt,
                        max_attempts,
                        track["title"],
                        exc,
                    )
                    time.sleep(0.8)

        if ready_path is None:
            err_cat, err_label = _classify_yt_error(last_exc)
            logger.error("Failed to render WAV for '%s' (%s): %s", track["title"], err_cat, last_exc)
            with self._lock:
                if self._render_seq == seq:
                    if track["source"] == "youtube":
                        now = time.time()
                        self._last_yt_bg_attempt_at = now
                        self._next_yt_delay_sec = self._compute_next_yt_delay()
                        if err_cat == "bot_check":
                            self._yt_bg_cooldown_until = max(self._yt_bg_cooldown_until, now + PREBUFFER_BOT_BACKOFF_SECS[0])
                    self.status = "error"
                    self.stream_url = ""
                    if err_cat == "bot_check":
                        self.last_error = "YouTube rate-limited / bot check — wait a moment and tap Retry."
                    else:
                        self.last_error = f"{err_label} — tap Retry."
                    self._active_job = None
                    self.updated_at = time.time()
            return

        with self._lock:
            if self._render_seq != seq:
                _safe_unlink(ready_path)
                return
            if track["source"] == "youtube":
                self._last_yt_bg_attempt_at = time.time()
                self._next_yt_delay_sec = self._compute_next_yt_delay()
                self._yt_bg_cooldown_until = 0.0
            self._ready_wav_path = ready_path
            self._active_job = None
            self.stream_mode = "WAV"
            self.stream_url = "/stream/current.wav"
            self.status = "playing"
            self.last_error = ""
            self.track_version_id += 1
            self._reset_playback_timer_locked(ready_path)
            self.updated_at = time.time()

        self._cleanup_safe()
        self._sync_next_prebuffer()

    def play_now(self, payload: TrackPayload) -> Dict[str, Any]:
        track = self._make_track_dict(payload)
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
            _cleanup_old_wav_files(keep_paths=None, keep_prefixes=None)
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
                if self.stream_mode == "HLS-AAC" and self._active_hls is not None and not self._active_hls.is_live:
                    self.track_version_id += 1
                    self.updated_at = time.time()
                    logger.info("Repeat-1 replaying cached HLS event stream: %s", self.current_track["title"])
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
        _cleanup_old_wav_files(keep_paths=None, keep_prefixes=None)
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

    def retry_queue(self, index: Optional[int]) -> Dict[str, Any]:
        """Reset retry state for a queued track and trigger immediate background pre-buffer retry."""
        with self._lock:
            if index is None or index < 0 or index >= len(self.queue):
                raise HTTPException(status_code=400, detail="Invalid queue index.")
            track = self.queue[index]
            tid = track["id"]
            existing_wav = self._prebuffer_wavs.get(tid)
            if existing_wav is not None and existing_wav.is_file():
                return self.get_state()
            if self._prebuffer_active_track_id == tid:
                return self.get_state()
            self._clear_prebuffer_track_meta_locked(tid)
            self._prebuffer_manual_retry_ids.add(tid)
            self.updated_at = time.time()
            logger.info("[queue] Manual pre-buffer retry requested for '%s'", track["title"])
        self._sync_next_prebuffer()
        return self.get_state()


dock_state = DockStateManager()


# ---------------------------------------------------------------------------
# Zone 4: Lumei Smart Vibe & DJ Hotline Engine (SKILL-L33 Connected)
# ---------------------------------------------------------------------------
class LumeiVibeInterrogator:
    """SKILL-L33 The Emotional Resonance Architect (Fast YouTube Innertube Interrogator)."""

    CLUSTERS: Dict[str, Dict[str, Any]] = {
        "jpop_chill": {
            "name": "J-Pop & Asian Chill",
            "badge": "J-Pop Sunlit Chill",
            "insight": "แสงแดดยามเช้าและเสียงร้องสดใส ไร้แรงกดดัน",
            "keywords": ["akb", "goose", "kobasolo", "yui", "ohara", "washio", "suzuki", "j-pop", "anime"],
            "seeds": [
                {"artist": "AKB48", "query": "AKB48 acoustic live"},
                {"artist": "Goose house", "query": "Goose house acoustic cover"},
                {"artist": "kobasolo", "query": "kobasolo acoustic cover"},
                {"artist": "YUI", "query": "YUI acoustic live session"},
                {"artist": "Sakurako Ohara", "query": "Sakurako Ohara acoustic"},
                {"artist": "Reina Washio", "query": "Reina Washio THE FIRST TAKE"},
                {"artist": "Airi Suzuki", "query": "Airi Suzuki THE FIRST TAKE"},
            ],
        },
        "thai_acoustic": {
            "name": "Thai Indie & Acoustic Live",
            "badge": "Thai Acoustic Live",
            "insight": "โฟล์คป๊อปไทยฟังสบาย จังหวะลมหายใจอบอุ่น",
            "keywords": ["ปาล์มมี่", "palmy", "sarah", "ink", "waruntorn", "no one else", "bakery", "gun gun", "ชงเจริญ", "ดนตรีสด"],
            "seeds": [
                {"artist": "ปาล์มมี่", "query": "ปาล์มมี่ acoustic unplugged"},
                {"artist": "sarah salola", "query": "sarah salola live acoustic"},
                {"artist": "Ink Waruntorn", "query": "Ink Waruntorn acoustic live"},
                {"artist": "No One Else", "query": "No One Else acoustic"},
                {"artist": "Bakery Music", "query": "Bakery Music acoustic chill"},
                {"artist": "GUN GUN", "query": "GUN GUN acoustic session"},
                {"artist": "ดนตรีสด นั่งชิลล์", "query": "ดนตรีสด acoustic cover ชิลๆ"},
            ],
        },
        "bossa_soul": {
            "name": "Jazz, Soul & Bossa Nova",
            "badge": "Bossa & Seaside Soul",
            "insight": "บอสซาโนวาชิลล์ริมทะเล กรูฟนุ่มนวลโปร่งสบาย",
            "keywords": ["olivia", "ong", "lisa ono", "bossa", "jazz", "soul", "seaside"],
            "seeds": [
                {"artist": "Olivia Ong", "query": "Olivia Ong live acoustic"},
                {"artist": "Lisa Ono", "query": "Lisa Ono bossa nova live"},
                {"artist": "Little Love Jazz", "query": "Little Love Jazz acoustic"},
                {"artist": "Ariña Neo-Soul", "query": "Ariña Neo-Soul chill session"},
                {"artist": "Seaside Soul", "query": "Seaside soul bossa acoustic"},
            ],
        },
        "piano_virtuoso": {
            "name": "Piano & Classical",
            "badge": "Piano Sanctuary",
            "insight": "เปียโนบรรเลงละมุน Negative Space กว้าง เปิดพื้นที่ให้จิตใจได้พัก",
            "keywords": ["piano", "classical", "rousseau", "jurrivh", "brubeck", "olafur"],
            "seeds": [
                {"artist": "Rousseau", "query": "Rousseau relaxing piano"},
                {"artist": "Jurrivh", "query": "Jurrivh piano solo"},
                {"artist": "The Dave Brubeck Quartet", "query": "The Dave Brubeck Quartet cool jazz"},
                {"artist": "Relaxing Piano", "query": "Relaxing Anime Piano Covers for Sleeping"},
            ],
        },
        "lofi_study": {
            "name": "Lofi & Study Beats",
            "badge": "Lofi Study Sanctuary",
            "insight": "บีทผ่อนคลายคลอการทำงาน ไร้เสียงกวนสมาธิ",
            "keywords": ["lofi", "study", "oneul", "soft mind", "sereneminds"],
            "seeds": [
                {"artist": "Oneul", "query": "Oneul piano study beat"},
                {"artist": "Soft Mind", "query": "Soft Mind lofi chill beats"},
                {"artist": "Quiet Quest", "query": "Quiet Quest calm study music"},
                {"artist": "SereneMinds", "query": "SereneMinds relaxing cafe beats"},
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
        self.last_cluster_key: str = "thai_acoustic"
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
            return random.choice(["thai_acoustic", "jpop_chill", "bossa_soul", "piano_virtuoso"])
        low = current_title.lower()
        if any("\u3040" <= c <= "\u30ff" or "\u4e00" <= c <= "\u9fff" for c in current_title):
            return "jpop_chill"
        for k, cl in self.CLUSTERS.items():
            for kw in cl["keywords"]:
                if kw in low:
                    return k
        if any("\u0e00" <= c <= "\u0e7f" for c in current_title):
            return "thai_acoustic"
        return random.choice(["thai_acoustic", "jpop_chill", "bossa_soul", "piano_virtuoso"])

    def _worker_fetch(self, cluster_key: str) -> None:
        with self.lock:
            if self.is_fetching:
                return
            self.is_fetching = True

        try:
            self.last_cluster_key = cluster_key
            cluster = self.CLUSTERS.get(cluster_key, self.CLUSTERS["thai_acoustic"])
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
        cluster_key = random.choice(choices) if choices else "thai_acoustic"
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
            custom_insight = "🎙️ ดีเจจัดให้: เพลงญี่ปุ่น AI Ballad & J-Pop ละมุนใจ"
        elif "reiki" in low or "healing" in low:
            badge_title = "Healing"
            custom_insight = "🎙️ ดีเจจัดให้: คลื่นความถี่บำบัด Inner Healing & Reiki"
        elif "river flows" in low or "yiruma" in low:
            badge_title = "River Flows"
            custom_insight = "🎙️ ดีเจจัดให้: เปียโนบรรเลง Flow State (River Flows in You Style)"
        else:
            badge_title = cleaned[:16].strip()
            custom_insight = f'🎙️ จัดให้ตามคำขอ: "{prompt[:35]}"'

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
    client: Optional[str] = Query(default=None),
    armed: Optional[int] = Query(default=None),
) -> JSONResponse:
    if client == "player":
        dock_state.record_player_heartbeat(armed=bool(armed))
    elif pos is not None or dur is not None:
        dock_state.record_player_heartbeat(armed=True)
    else:
        dock_state.record_remote_heartbeat()
    if pos is not None or dur is not None:
        dock_state.update_player_telemetry(pos=pos, dur=dur, ver=ver)
    return JSONResponse(content=dock_state.get_state(), headers=NO_CACHE_HEADERS)


@app.post("/api/command")
async def post_command(cmd: CommandRequest) -> JSONResponse:
    dock_state.record_remote_heartbeat()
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
    elif action == "retry_queue":
        state = dock_state.retry_queue(cmd.index)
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
                "message": "This track is already in your music library.",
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
                "message": f"มีไฟล์นี้อยู่แล้ว: {dest_path.name}",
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
            "message": f"บันทึกแล้ว: {dest_path.name}",
        },
        headers=NO_CACHE_HEADERS,
    )


# ---------------------------------------------------------------------------
# Audio Streaming Endpoints (True Finite WAV 16/44.1 + HTTP 206 Range Support)
# ---------------------------------------------------------------------------
@app.get("/stream/silence.wav")
async def stream_silence() -> Response:
    if not SILENCE_WAV_PATH.is_file() or SILENCE_WAV_PATH.stat().st_size != len(SILENT_WAV_BYTES):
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


@app.get("/stream/hls/{session_id}/index.m3u8")
async def stream_hls_playlist(session_id: str) -> Response:
    hls = dock_state.get_active_hls(session_id)
    if hls is None or not hls.playlist_path.is_file():
        raise HTTPException(status_code=404, detail="HLS playlist not available.")
    content = hls.playlist_path.read_bytes()
    return Response(
        content=content,
        media_type="application/vnd.apple.mpegurl",
        headers=NO_CACHE_HEADERS,
    )


@app.get("/stream/hls/{session_id}/{segment_name}")
async def stream_hls_segment(session_id: str, segment_name: str) -> Response:
    if not re.match(r"^seg_\d+\.ts$", segment_name):
        raise HTTPException(status_code=400, detail="Invalid HLS segment name.")
    hls = dock_state.get_active_hls(session_id)
    if hls is None:
        raise HTTPException(status_code=404, detail="HLS session expired.")
    seg_path = (hls.hls_dir / segment_name).resolve()
    try:
        seg_path.relative_to(hls.hls_dir.resolve())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid segment path.") from exc
    if not seg_path.is_file():
        raise HTTPException(status_code=404, detail="HLS segment not ready.")
    return FileResponse(
        path=seg_path,
        media_type="video/MP2T",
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
<title>30-PIN WI-FI DOCK</title>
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
            <span id="brandLabel">30-PIN WI-FI DOCK</span>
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
        <div id="footerCell">HYBRID WAV 16/44.1 &middot; HLS 256K &middot; 30-PIN DOCK</div>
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
    var isKeepingAlive = false;
    var hasPlayedCurrent = false;
    var pendingAutoPlay = false;
    var lastEndedVersion = -1;
    var lastSeekId = -1;
    var pollInFlight = false;
    var pollStartedAt = 0;
    var activePollXhr = null;
    var retryTimer1 = null;
    var retryTimer2 = null;
    var retryTimer3 = null;
    var errorRetryTimer = null;
    var errorRetryCount = 0;

    function setText(el, text) {
        if (el) {
            el.innerHTML = "";
            el.appendChild(document.createTextNode(text));
        }
    }

    function clearPlayTimers() {
        if (retryTimer1) {
            clearTimeout(retryTimer1);
            retryTimer1 = null;
        }
        if (retryTimer2) {
            clearTimeout(retryTimer2);
            retryTimer2 = null;
        }
        if (retryTimer3) {
            clearTimeout(retryTimer3);
            retryTimer3 = null;
        }
        if (errorRetryTimer) {
            clearTimeout(errorRetryTimer);
            errorRetryTimer = null;
        }
    }

    function sendCommand(payloadObj, onSuccess) {
        try {
            var xhr = new XMLHttpRequest();
            xhr.open("POST", "/api/command?_=" + new Date().getTime(), true);
            xhr.setRequestHeader("Content-Type", "application/json");
            xhr.timeout = 5000;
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
        } catch (e) {
            // ignore transient command send error
        }
    }

    function tryPlayAudio() {
        try {
            audio.play();
        } catch (e) {
            // iOS 7 fallback handled by canplay / retry timers
        }
    }

    function startSilenceKeepAlive() {
        if (!isArmed) {
            return;
        }
        clearPlayTimers();
        isPlayingRealTrack = false;
        hasPlayedCurrent = false;
        pendingAutoPlay = false;
        if (isKeepingAlive && !audio.paused && audio.src && audio.src.indexOf("/stream/silence.wav") !== -1) {
            return;
        }
        isKeepingAlive = true;
        try {
            audio.pause();
        } catch (e) {
            // ignore
        }
        audio.loop = true;
        audio.src = "/stream/silence.wav?_=" + new Date().getTime();
        audio.load();
        tryPlayAudio();
    }

    function stopSilenceKeepAlive() {
        isKeepingAlive = false;
        audio.loop = false;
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
        clearPlayTimers();
        stopSilenceKeepAlive();
        activeStreamUrl = streamUrl || "/stream/current.wav";
        isPlayingRealTrack = true;
        hasPlayedCurrent = false;
        pendingAutoPlay = true;
        errorRetryCount = 0;

        try {
            audio.pause();
        } catch (e) {
            // cleanly release previous iOS 7 CoreMedia socket before switching
        }
        audio.loop = false;
        audio.src = activeStreamUrl + "?t=" + new Date().getTime() + "&v=" + activeVersionId;
        audio.load();
        tryPlayAudio();

        retryTimer1 = setTimeout(function () {
            if (isArmed && isPlayingRealTrack && activeStatus === "playing" && pendingAutoPlay && audio.paused) {
                tryPlayAudio();
            }
        }, 700);
        retryTimer2 = setTimeout(function () {
            if (isArmed && isPlayingRealTrack && activeStatus === "playing" && pendingAutoPlay && audio.paused) {
                tryPlayAudio();
            }
        }, 1800);
        retryTimer3 = setTimeout(function () {
            if (isArmed && isPlayingRealTrack && activeStatus === "playing" && pendingAutoPlay && audio.paused) {
                tryPlayAudio();
            }
        }, 3500);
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
        var modeText = state.stream_mode === "HLS-AAC" ? "HLS 256K AAC STREAM" : (state.stream_mode === "MP3-320" ? "MP3 320K STREAM" : "WAV 16/44.1 PCM");
        var qLen = state.queue_length || 0;
        var repeatText = state.repeat_one ? "  |  REPEAT 1" : "";
        var readyText = state.next_ready ? "  |  NEXT READY" : "";

        setText(queueInfo, "QUEUE: " + qLen + readyText + repeatText);
        if (track && footerCell) {
            setText(footerCell, modeText + "  -  30-PIN WI-FI DOCK");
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
            setText(statusPill, state.stream_mode === "HLS-AAC" ? "HLS" : (state.stream_mode === "MP3-320" ? "MP3" : "WAV"));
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
            } else if (nextStatus === "buffering" || nextStatus === "idle") {
                startSilenceKeepAlive();
            } else {
                clearPlayTimers();
                stopSilenceKeepAlive();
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
            if (nextStatus === "buffering" || nextStatus === "idle") {
                startSilenceKeepAlive();
            } else if (nextStatus === "paused") {
                clearPlayTimers();
                stopSilenceKeepAlive();
                pendingAutoPlay = false;
                audio.pause();
            } else if (nextStatus === "playing" && track && nextUrl) {
                if (
                    isPlayingRealTrack
                    && !audio.error
                    && audio.src
                    && audio.src.indexOf(nextUrl) !== -1
                    && audio.src.indexOf("v=" + activeVersionId) !== -1
                ) {
                    pendingAutoPlay = true;
                    tryPlayAudio();
                } else {
                    startCurrentStream(nextUrl);
                }
            } else if (nextStatus === "error") {
                clearPlayTimers();
                stopSilenceKeepAlive();
                isPlayingRealTrack = false;
                pendingAutoPlay = false;
                audio.pause();
                audio.removeAttribute("src");
                audio.load();
            }
        } else if (nextStatus === "playing" && track && nextUrl && !isPlayingRealTrack) {
            startCurrentStream(nextUrl);
        }

        applyPendingSeek(state);
    }

    function finishPoll(xhr) {
        if (activePollXhr === xhr) {
            activePollXhr = null;
        }
        pollInFlight = false;
    }

    function pollState() {
        checkClientEndOfTrack();
        var now = new Date().getTime();
        if (pollInFlight) {
            if (now - pollStartedAt > 5500) {
                if (activePollXhr) {
                    try {
                        activePollXhr.abort();
                    } catch (e) {
                        // ignore abort error
                    }
                    activePollXhr = null;
                }
                pollInFlight = false;
            } else {
                return;
            }
        }
        pollInFlight = true;
        pollStartedAt = now;
        var url = "/api/state?_=" + now + "&client=player&armed=" + (isArmed ? "1" : "0");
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
        try {
            var xhr = new XMLHttpRequest();
            activePollXhr = xhr;
            xhr.open("GET", url, true);
            try {
                xhr.timeout = 4500;
            } catch (e) {
                // older WebKit fallback handled by pollStartedAt watchdog
            }
            xhr.ontimeout = function () {
                finishPoll(xhr);
                setText(statusPill, "RETRY");
            };
            xhr.onerror = function () {
                finishPoll(xhr);
                setText(statusPill, "OFFLINE");
            };
            xhr.onabort = function () {
                finishPoll(xhr);
            };
            xhr.onreadystatechange = function () {
                if (xhr.readyState === 4) {
                    finishPoll(xhr);
                    if (xhr.status === 200) {
                        try {
                            var data = JSON.parse(xhr.responseText);
                            applyState(data);
                        } catch (e) {
                            setText(ledStatus, "SYNC ERROR");
                        }
                    } else if (xhr.status !== 0) {
                        setText(statusPill, "OFFLINE");
                    }
                }
            };
            xhr.send(null);
        } catch (e) {
            pollInFlight = false;
            activePollXhr = null;
        }
    }

    function onAudioReady() {
        if (isArmed && isPlayingRealTrack && activeStatus === "playing" && pendingAutoPlay && audio.paused) {
            tryPlayAudio();
        }
    }

    audio.addEventListener("loadeddata", onAudioReady, false);
    audio.addEventListener("canplay", onAudioReady, false);
    audio.addEventListener("canplaythrough", onAudioReady, false);

    audio.addEventListener("playing", function () {
        if (isPlayingRealTrack) {
            pendingAutoPlay = false;
            hasPlayedCurrent = true;
            errorRetryCount = 0;
        }
    }, false);

    audio.addEventListener("error", function () {
        if (isArmed && isPlayingRealTrack && activeStatus === "playing" && activeStreamUrl && errorRetryCount < 2) {
            errorRetryCount += 1;
            if (errorRetryTimer) {
                clearTimeout(errorRetryTimer);
            }
            errorRetryTimer = setTimeout(function () {
                if (isArmed && isPlayingRealTrack && activeStatus === "playing") {
                    audio.loop = false;
                    audio.src = activeStreamUrl + "?t=" + new Date().getTime() + "&v=" + activeVersionId + "&r=" + errorRetryCount;
                    audio.load();
                    pendingAutoPlay = true;
                    tryPlayAudio();
                }
            }, 1200);
        }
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
        // Loop 2s silent WAV while idle/buffering so iOS 7 never suspends Safari!
        isPlayingRealTrack = false;
        isKeepingAlive = true;
        audio.loop = true;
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
  .header-badges {
    display: flex;
    align-items: center;
    gap: 6px;
    flex-shrink: 0;
  }
  .dock-link-pill {
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 0.04em;
    padding: 4px 8px;
    border-radius: 999px;
    white-space: nowrap;
    background: rgba(239, 68, 68, 0.14);
    color: #fca5a5;
    border: 1px solid rgba(239, 68, 68, 0.42);
  }
  .dock-link-pill.online {
    background: rgba(34, 197, 94, 0.14);
    color: #86efac;
    border-color: rgba(34, 197, 94, 0.42);
  }
  .dock-link-pill.unarmed {
    background: rgba(245, 158, 11, 0.16);
    color: #fcd34d;
    border-color: rgba(245, 158, 11, 0.45);
  }
  .dock-warn-banner {
    max-width: 760px;
    margin: 0 auto 8px;
    padding: 6px 10px;
    border-radius: 9px;
    font-size: 11px;
    font-weight: 600;
    background: rgba(245, 158, 11, 0.14);
    color: #fcd34d;
    border: 1px solid rgba(245, 158, 11, 0.42);
    display: none;
    text-align: center;
  }
  .dock-warn-banner.offline {
    background: rgba(239, 68, 68, 0.15);
    color: #fca5a5;
    border-color: rgba(239, 68, 68, 0.45);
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
  .q-retrying {
    background: rgba(249, 115, 22, 0.18);
    color: #fdba74;
    border: 1px solid rgba(249, 115, 22, 0.45);
  }
  .q-failed {
    background: rgba(239, 68, 68, 0.18);
    color: #fca5a5;
    border: 1px solid rgba(239, 68, 68, 0.45);
  }
  .q-err-hint {
    color: #fdba74;
    font-size: 11px;
  }
  .q-err-hint.failed {
    color: #fca5a5;
  }
  .btn-retry {
    border-color: rgba(249, 115, 22, 0.55) !important;
    color: #fdba74 !important;
    background: rgba(249, 115, 22, 0.12) !important;
  }
  .btn-retry:hover {
    background: rgba(249, 115, 22, 0.24) !important;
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
    <div class="header-badges">
      <span id="dockLinkPill" class="dock-link-pill">&#9888; Dock Offline</span>
      <span id="dockStatusBadge" class="status-badge">IDLE</span>
    </div>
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
        <span id="serverHealthPill" class="server-pill">&#9679; กำลังเช็กเซิร์ฟเวอร์...</span>
      </div>

      <div class="dj-hotline-box">
        <form class="dj-input-row" onsubmit="submitDJRequest(event)">
          <input id="djRequestInput" class="dj-input" type="text"
                 placeholder="&#127897;&#65039; สายตรง DJ Lumei... เช่น AI Music, #reikihealing, River Flows in You, vocal jazz"
                 autocomplete="off">
          <div class="dj-btn-group">
            <button class="btn btn-purple" type="submit">&#127897;&#65039; ขอเพลง</button>
            <button class="btn" type="button" onclick="refreshVibeRecs()">&#127922; สุ่ม Vibe</button>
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
        <div class="empty">กำลังจูน Vibe จากคลัง DNA ดนตรี (SKILL-L33)...</div>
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
      <div class="empty">Search a song or paste a YouTube link to stream bit-perfect 16-bit/44.1kHz WAV PCM (or HLS 256k for >56 min) to your 30-Pin Dock.</div>
    </div>
  </section>

  <!-- Tab 2: Local Lossless Library -->
  <section id="panelLibrary" class="panel">
    <div class="lib-toolbar">
      <button class="btn btn-primary" type="button" onclick="sendCmd({ action: 'shuffle_library' })">&#128256; Shuffle All Music</button>
      <button class="btn" type="button" onclick="loadLibrary()">&#8635; Refresh</button>
    </div>
    <div class="search-row">
      <input id="libFilter" type="text" placeholder="Filter FLAC / WAV / M4A / OPUS / MP3..." oninput="renderLibrary()">
    </div>
    <div id="libList" class="list">
      <div class="empty">Loading music library...</div>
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
  <div id="dockWarnBanner" class="dock-warn-banner"></div>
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
      container.innerHTML = '<div class="empty">กำลังจูน Vibe จากคลัง DNA ดนตรี...</div>';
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
          <button class="btn btn-purple btn-sm" type="button">&#9654; ฟังเลย</button>
          <button class="btn btn-sm" type="button">+ ต่อคิว</button>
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
      showToast("กำลังค้นหาลิงก์ YouTube...");
      try {
        const res = await fetch("/api/search?q=" + encodeURIComponent(rec.query));
        const data = await res.json();
        if (res.ok && data.results && data.results.length > 0) {
          track = data.results[0];
        } else {
          showToast("ไม่พบลิงก์สตรีมสำหรับเพลงนี้");
          return;
        }
      } catch (err) {
        showToast("เชื่อมต่อล้มเหลว");
        return;
      }
    }
    await sendCmd({ action: action, track: track });
  }

  async function loadVibeRecs() {
    const container = document.getElementById("recsList");
    container.innerHTML = '<div class="empty" style="color:#c084fc;">&#10024; กำลังจูน Vibe จากคลัง DNA ดนตรี (SKILL-L33)...</div>';
    try {
      const res = await fetch("/api/recs/vibe?_=" + Date.now(), { cache: "no-store" });
      if (res.ok) {
        renderRecs(await res.json());
      }
    } catch (err) {
      container.innerHTML = '<div class="empty">โหลด Vibe แนะนำไม่สำเร็จ กดสุ่ม Vibe ใหม่อีกครั้ง</div>';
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
    container.innerHTML = `<div class="empty" style="color:#c084fc;">&#128251; DJ Lumei กำลังจูนคลื่นรับคำขอ: "${escapeHtml(prompt)}"...</div>`;
    try {
      const res = await fetch("/api/recs/request", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ prompt: prompt })
      });
      const data = await res.json();
      renderRecs(data);
      showToast(`DJ Lumei จัดเพลงให้ตามคำขอ: "${prompt.slice(0, 22)}"`);
    } catch (err) {
      showToast("การขอเพลงขัดข้อง กรุณาลองใหม่");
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
    container.innerHTML = '<div class="empty" style="color:#c084fc;">&#127922; กำลังสเกาต์หาเพลงใหม่จาก YouTube ตาม DNA ดนตรี...</div>';
    try {
      const res = await fetch("/api/recs/refresh?_=" + Date.now(), { cache: "no-store" });
      const data = await res.json();
      renderRecs(data);
      showToast("จูน Vibe ใหม่สำเร็จแล้ว");
    } catch (err) {
      showToast("การจูน Vibe ล้มเหลว");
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
      if (payload.action === "play_now") {
        const isCached = !!(state.current_track && state.current_track.cache_hit);
        showToast(isCached ? "⚡ Playing from Local Cache (0 YouTube hits)" : "Playing on 30-Pin Dock");
      }
      if (payload.action === "add_queue") {
        const lastQueued = (state.queue && state.queue.length > 0) ? state.queue[state.queue.length - 1] : state.current_track;
        const isCached = !!(lastQueued && lastQueued.cache_hit);
        showToast(isCached ? "⚡ Added from Local Cache (0 YouTube hits)" : "Added to Queue");
      }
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
    container.innerHTML = '<div class="empty">Scanning music library...</div>';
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
      container.innerHTML = '<div class="empty">No audio files found in MUSIC_LIBRARY_DIR (.flac, .wav, .m4a, .opus, .mp3).</div>';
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
      showToast(data.message || "Saved to music library");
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
    const dockLinkPill = document.getElementById("dockLinkPill");
    const dockWarnBanner = document.getElementById("dockWarnBanner");
    const serverPill = document.getElementById("serverHealthPill");
    const npLabel = document.getElementById("npLabel");

    if (dockLinkPill) {
      dockLinkPill.classList.remove("online", "unarmed");
      if (state.player_online && state.player_armed) {
        dockLinkPill.classList.add("online");
        dockLinkPill.innerHTML = "&#9679; iPhone 4s";
      } else if (state.player_online) {
        dockLinkPill.classList.add("unarmed");
        dockLinkPill.innerHTML = "&#9888; Tap Arm";
      } else {
        dockLinkPill.innerHTML = "&#9888; Dock Offline";
      }
    }
    if (dockWarnBanner) {
      dockWarnBanner.classList.remove("offline");
      if (!state.player_online && state.current_track && (state.status === "playing" || state.status === "buffering")) {
        dockWarnBanner.classList.add("offline");
        dockWarnBanner.style.display = "block";
        dockWarnBanner.innerHTML = "&#9888; iPhone 4s ขาดการเชื่อมต่อ &mdash; เปิดหน้า /player บน iPhone 4s แล้วกด TAP TO ARM DOCK";
      } else if (state.player_online && !state.player_armed && state.current_track) {
        dockWarnBanner.style.display = "block";
        dockWarnBanner.innerHTML = "&#9888; iPhone 4s เชื่อมต่อแล้ว แต่ยังไม่ได้ปลดล็อกเสียง &mdash; กด TAP TO ARM DOCK บนจอ iPhone 4s";
      } else {
        dockWarnBanner.style.display = "none";
      }
    }

    if (serverPill) {
      serverPill.classList.remove("warn", "offline");
      if (state.server_ready) {
        serverPill.innerHTML = "&#9679; พร้อมดึงเพลง &middot; yt-dlp + WAV";
      } else if (state.ffmpeg_ok && !state.yt_dlp_ok) {
        serverPill.classList.add("warn");
        serverPill.innerHTML = "&#9650; yt-dlp ไม่พร้อม (Local Only)";
      } else {
        serverPill.classList.add("offline");
        serverPill.innerHTML = "&#10005; ffmpeg ไม่พร้อมใช้งาน";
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
      ? (state.stream_mode === "HLS-AAC"
          ? '<span class="mode-pill mode-mp3">HLS 256k Stream</span>'
          : (state.stream_mode === "MP3-320"
              ? '<span class="mode-pill mode-mp3">MP3 320k Stream</span>'
              : '<span class="mode-pill mode-wav">WAV 16/44.1</span>'))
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
      const srcTag = state.current_track.cache_hit
        ? `LOCAL CACHE (${state.current_track.cached_format || "FILE"})`
        : state.current_track.source.toUpperCase();
      npArtist.textContent = `${state.current_track.artist} · ${srcTag}`;
    } else {
      npTitle.textContent = "Nothing playing";
      npArtist.textContent = "Select a track above";
    }
    btnPlayPause.textContent = state.status === "playing" ? "Pause" : (state.status === "error" ? "Retry" : "Play");

    const queue = state.queue || [];
    const readyCount = typeof state.prebuffered_count === "number"
      ? state.prebuffered_count
      : queue.filter((q) => q.buffer_status === "ready").length;
    const retryingCount = typeof state.retrying_count === "number"
      ? state.retrying_count
      : queue.filter((q) => q.buffer_status === "retrying").length;
    const failedCount = typeof state.failed_count === "number"
      ? state.failed_count
      : queue.filter((q) => q.buffer_status === "failed").length;
    const summaryParts = [];
    if (readyCount > 0) summaryParts.push(`${readyCount} Ready`);
    if (retryingCount > 0) summaryParts.push(`${retryingCount} Retrying`);
    if (failedCount > 0) summaryParts.push(`${failedCount} Failed`);
    const summaryText = summaryParts.length ? ` · ${summaryParts.join(" · ")}` : "";
    document.getElementById("queueHeader").textContent = `Up Next Queue (${queue.length}${summaryText})`;
    const qContainer = document.getElementById("queueList");

    if (!queue.length) {
      qContainer.innerHTML = '<div class="empty">Queue is empty.</div>';
      return;
    }

    qContainer.innerHTML = "";
    queue.forEach((item, idx) => {
      const bstat = item.buffer_status || (idx === 0 ? (state.next_ready ? "ready" : state.next_status) : "queued");
      const errReason = item.buffer_error || "";
      let nextBadge = "";
      if (bstat === "ready") {
        nextBadge = '<span class="q-pill q-ready">&#9889; Ready</span>';
      } else if (bstat === "buffering") {
        nextBadge = '<span class="q-pill q-buffering">&#9203; Buffering...</span>';
      } else if (bstat === "mp3_live") {
        nextBadge = '<span class="q-pill q-mp3">&#128251; HLS Stream</span>';
      } else if (bstat === "retrying") {
        const retryAttempt = item.retry_count || 1;
        const maxRetries = typeof item.max_retries === "number" ? item.max_retries : 3;
        const countdown = item.retry_in_sec > 0 ? ` &middot; ${item.retry_in_sec}s` : "";
        nextBadge = `<span class="q-pill q-retrying" title="${escapeHtml(errReason || "Waiting to retry")}">&#128260; Retrying (${retryAttempt}/${maxRetries}${countdown})</span>`;
      } else if (bstat === "failed") {
        nextBadge = `<span class="q-pill q-failed" title="${escapeHtml(errReason || "Pre-buffer failed")}">&#9888; Failed</span>`;
      }
      const showRetryBtn = bstat === "retrying" || bstat === "failed";
      const errHintHtml = (showRetryBtn && errReason)
        ? ` &middot; <span class="q-err-hint ${bstat === "failed" ? "failed" : ""}">${escapeHtml(errReason)}</span>`
        : "";
      const retryBtnHtml = showRetryBtn
        ? '<button class="btn btn-sm btn-retry" type="button" data-act="retry" title="Retry Pre-Buffer Now">&#8635; Retry</button>'
        : "";

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `
        <div class="meta">
          <div class="title">${idx + 1}. ${escapeHtml(item.title)}${nextBadge}</div>
          <div class="sub">${escapeHtml(item.artist)} &middot; ${escapeHtml(item.duration || item.source.toUpperCase())}${errHintHtml}</div>
        </div>
        <div class="actions">
          ${retryBtnHtml}
          <button class="btn btn-sm" type="button" data-act="up" title="Move Up" ${idx === 0 ? "disabled" : ""}>&#9650;</button>
          <button class="btn btn-sm" type="button" data-act="down" title="Move Down" ${idx === queue.length - 1 ? "disabled" : ""}>&#9660;</button>
          <button class="btn btn-sm" type="button" data-act="del" title="Remove">&#10005;</button>
        </div>
      `;
      const retryBtn = card.querySelector('[data-act="retry"]');
      if (retryBtn) {
        retryBtn.onclick = () => sendCmd({ action: "retry_queue", index: idx });
      }
      card.querySelector('[data-act="up"]').onclick = () => sendCmd({ action: "move_queue", index: idx, to_index: idx - 1 });
      card.querySelector('[data-act="down"]').onclick = () => sendCmd({ action: "move_queue", index: idx, to_index: idx + 1 });
      card.querySelector('[data-act="del"]').onclick = () => sendCmd({ action: "remove_queue", index: idx });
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
      const dockLinkPill = document.getElementById("dockLinkPill");
      if (dockLinkPill) {
        dockLinkPill.classList.remove("online", "unarmed");
        dockLinkPill.innerHTML = "&#9888; Dock Offline";
      }
      const serverPill = document.getElementById("serverHealthPill");
      if (serverPill) {
        serverPill.classList.remove("warn");
        serverPill.classList.add("offline");
        serverPill.innerHTML = "&#10005; Laptop Server Offline";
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
    """Verify ffmpeg, yt-dlp, ensure music_library exists, and print LAN URLs."""
    MUSIC_LIBRARY_DIR.mkdir(parents=True, exist_ok=True)
    ffmpeg_path = shutil.which("ffmpeg")
    yt_dlp_path = shutil.which("yt-dlp")
    lan_ip = detect_lan_ip()

    print("=" * 68)
    print("  LUMEI SOUND DECK — 30-PIN WI-FI DOCK STREAMER (iPhone 4s / iOS 7.1.2)")
    print("=" * 68)
    print(f"  [ffmpeg]        : {'OK -> ' + ffmpeg_path if ffmpeg_path else 'MISSING! Please install ffmpeg and add to PATH.'}")
    print(f"  [yt-dlp]        : {'OK -> ' + yt_dlp_path if yt_dlp_path else 'MISSING! Run: pip install yt-dlp'}")
    print(f"  [music_library] : {MUSIC_LIBRARY_DIR.resolve()}")
    print("-" * 68)
    print(f"  Player URL (iPhone 4s - iOS 7.1.2): http://{lan_ip}:{PORT}/player")
    print(f"  Remote URL (Main Phone)           : http://{lan_ip}:{PORT}/remote")
    print("=" * 68)

    if not ffmpeg_path:
        logger.error("ffmpeg is required for audio transcoding. Install ffmpeg before streaming.")
    if not yt_dlp_path:
        logger.warning("yt-dlp is missing. YouTube search/streaming will be unavailable until installed.")


_win_ctrl_handler_ref = None


def _install_shutdown_cleanup_hooks() -> None:
    """Guarantee queue & Temp WAV cache are cleared to silence.wav on exit or Windows console close."""
    global _win_ctrl_handler_ref
    atexit.register(dock_state.shutdown_all)
    if platform.system() == "Windows":
        try:
            handler_type = ctypes.WINFUNCTYPE(ctypes.c_bool, ctypes.c_uint)

            def _ctrl_handler(_ctrl_type: int) -> bool:
                try:
                    dock_state.shutdown_all()
                except (OSError, RuntimeError) as exc:
                    logger.warning("Shutdown cleanup warning: %s", exc)
                return False

            _win_ctrl_handler_ref = handler_type(_ctrl_handler)
            ctypes.windll.kernel32.SetConsoleCtrlHandler(_win_ctrl_handler_ref, True)
        except Exception as exc:
            logger.debug("Windows console ctrl handler setup skipped: %s", exc)


if __name__ == "__main__":
    _install_shutdown_cleanup_hooks()
    run_preflight_checks()
    uvicorn.run(app, host=HOST, port=PORT, log_level="info")
