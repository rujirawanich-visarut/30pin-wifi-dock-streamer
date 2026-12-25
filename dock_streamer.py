#!/usr/bin/env python3
"""
30-Pin Wi-Fi Dock Streamer (Legacy iOS Audio Bridge)
Single-file FastAPI server providing:
  - GET  /player              : Strict ES5 + Legacy CSS audio receiver for iOS 7.1.2 Safari
  - GET  /remote              : Modern Responsive Dark UI remote control
  - GET  /display             : Vintage Analog Hi-Fi Deck Display with Real Stereo RMS VU Meters
  - GET  /api/state           : Current playback state, queue, and track_version_id (no-cache)
  - GET  /api/display/vu      : Real Stereo L/R RMS VU envelope (10 Hz, stdlib wave+array+math)
  - GET  /api/display/cover   : Zero-disk local cover art resolver (sibling file or ffmpeg pipe)
  - POST /api/command         : Playback & queue control commands
  - GET  /api/search          : YouTube search (ytsearch8:) or direct URL inspection via yt-dlp
  - GET  /api/library         : Local lossless audio scanner (MUSIC_LIBRARY_DIR)
  - GET  /stream/current.wav  : Finite 16-bit/44.1kHz WAV PCM stream with HTTP 206 Partial Content
  - GET  /stream/hls/{sid}/*  : Apple Native HLS v3 (AAC 256kbps MPEG-TS) for >600MB & Live Streams
  - GET  /stream/silence.wav  : Minimal silent WAV for iOS 7 Safari audio-gesture unlock
"""

from __future__ import annotations

import array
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
import webbrowser
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field

try:
    import pychromecast  # type: ignore[import-not-found]
    import zeroconf as _zeroconf  # type: ignore[import-not-found]
    from pychromecast.discovery import CastBrowser, SimpleCastListener  # type: ignore[import-not-found]
    PYCHROMECAST_AVAILABLE = True
except ImportError:
    pychromecast = None  # type: ignore[assignment]
    _zeroconf = None  # type: ignore[assignment]
    CastBrowser = None  # type: ignore[assignment]
    SimpleCastListener = None  # type: ignore[assignment]
    PYCHROMECAST_AVAILABLE = False

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8080"))
BASE_DIR = Path(__file__).resolve().parent
MUSIC_LIBRARY_DIR = Path(os.environ.get("MUSIC_LIBRARY_DIR", os.path.join(os.getcwd(), "music_library")))
TEMP_WAV_DIR = Path(
    os.environ.get("LUMEI_TEMP_DIR", str(Path(tempfile.gettempdir()) / "lumei_dock_wav_cache"))
)
SILENCE_WAV_PATH = TEMP_WAV_DIR / "silence.wav"
SUPPORTED_AUDIO_EXTENSIONS = {".flac", ".wav", ".m4a", ".opus", ".mp3"}
LOCAL_FORMAT_PRIORITY = {".flac": 0, ".wav": 1, ".m4a": 2, ".opus": 3, ".mp3": 4}
ENABLE_LOCAL_CACHE_LOOKUP = os.environ.get("ENABLE_LOCAL_CACHE_LOOKUP", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
LOUDNORM_FILTER = "dynaudnorm=f=500:g=31:p=0.89:m=10:c=1:b=1"
NORMALIZE_MODES = ("off", "yt_only", "all")
_raw_norm_env = os.environ.get("NORMALIZE_MODE", "yt_only").strip().lower()
DEFAULT_NORMALIZE_MODE = _raw_norm_env if _raw_norm_env in NORMALIZE_MODES else "yt_only"


def should_normalize_track(track: Optional[Dict[str, Any]], mode: str) -> bool:
    """Return True if EBU R128 (-14 LUFS) loudnorm should be applied for this track & mode."""
    if not track or mode == "off":
        return False
    if mode == "all":
        return True
    # "yt_only": normalize YouTube streams & YouTube-cached tracks; keep true Local Lossless Bit-Perfect
    return track.get("source") == "youtube" or bool(track.get("cache_hit"))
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


class QuickAddRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=300)


class CastSelectRequest(BaseModel):
    target: str = Field(..., min_length=1, max_length=120)


class CastToggleRequest(BaseModel):
    target: str = Field(..., min_length=1, max_length=120)
    enabled: bool


class CastVolumeRequest(BaseModel):
    level: float = Field(..., ge=0.0, le=1.0)
    target: Optional[str] = Field(default=None, max_length=120)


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


def extract_youtube_video_id(url: str) -> str:
    """Extract 11-character YouTube video ID from standard watch/youtu.be/shorts/live URLs."""
    if not url:
        return ""
    patterns = (
        r"[?&]v=([a-zA-Z0-9_-]{11})",
        r"youtu\.be/([a-zA-Z0-9_-]{11})",
        r"youtube\.com/(?:shorts|embed|live)/([a-zA-Z0-9_-]{11})",
    )
    for pat in patterns:
        m = re.search(pat, url)
        if m:
            return m.group(1)
    return ""


_SUGGESTED_YT_CACHE: "OrderedDict[str, List[Dict[str, Any]]]" = OrderedDict()
_SUGGESTED_CACHE_LOCK = threading.Lock()
_SUGGESTED_CACHE_MAX = 30


def _extract_innertube_text(obj: Any) -> str:
    if not isinstance(obj, dict):
        return ""
    if isinstance(obj.get("simpleText"), str):
        return obj["simpleText"].strip()
    if isinstance(obj.get("content"), str):
        return obj["content"].strip()
    runs = obj.get("runs")
    if isinstance(runs, list) and runs:
        return "".join(str(r.get("text", "")) for r in runs if isinstance(r, dict)).strip()
    return ""


def _parse_innertube_next_items(data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Extract related videos from Innertube /youtubei/v1/next (compactVideoRenderer & lockupViewModel)."""
    results_list = (
        data.get("contents", {})
        .get("twoColumnWatchNextResults", {})
        .get("secondaryResults", {})
        .get("secondaryResults", {})
        .get("results", [])
    )
    if not isinstance(results_list, list):
        return []

    items: List[Dict[str, Any]] = []
    seen: set[str] = set()

    for entry in results_list:
        if not isinstance(entry, dict):
            continue

        # Format A: compactVideoRenderer
        cv = entry.get("compactVideoRenderer")
        if isinstance(cv, dict):
            vid = str(cv.get("videoId") or "").strip()
            title = _extract_innertube_text(cv.get("title"))
            artist = _extract_innertube_text(cv.get("longBylineText")) or _extract_innertube_text(cv.get("shortBylineText")) or "YouTube"
            duration = _extract_innertube_text(cv.get("lengthText"))
            if len(vid) == 11 and title and vid not in seen:
                seen.add(vid)
                items.append(
                    {
                        "video_id": vid,
                        "title": title,
                        "artist": artist,
                        "duration": duration,
                        "source": "youtube",
                        "target": f"https://www.youtube.com/watch?v={vid}",
                        "thumbnail": f"https://i.ytimg.com/vi/{vid}/mqdefault.jpg",
                    }
                )
            continue

        # Format B: lockupViewModel (newer YouTube WEB /next responses)
        lv = entry.get("lockupViewModel")
        if isinstance(lv, dict):
            vid = str(lv.get("contentId") or "").strip()
            meta_vm = lv.get("metadata", {}).get("lockupMetadataViewModel", {})
            title = _extract_innertube_text(meta_vm.get("title"))
            artist = "YouTube"
            rows = (
                meta_vm.get("metadata", {})
                .get("contentMetadataViewModel", {})
                .get("metadataRows", [])
            )
            if isinstance(rows, list) and rows:
                parts = rows[0].get("metadataParts", [])
                if isinstance(parts, list) and parts:
                    cand_artist = _extract_innertube_text(parts[0].get("text"))
                    if cand_artist:
                        artist = cand_artist
            duration = ""
            overlays = lv.get("contentImage", {}).get("thumbnailViewModel", {}).get("overlays", [])
            if isinstance(overlays, list):
                for ov in overlays:
                    badges = ov.get("thumbnailBottomOverlayViewModel", {}).get("badges", []) if isinstance(ov, dict) else []
                    for b in badges:
                        txt = str(b.get("thumbnailBadgeViewModel", {}).get("text", "")).strip() if isinstance(b, dict) else ""
                        if txt and re.search(r"\d+:\d{2}", txt):
                            duration = txt
                            break
                    if duration:
                        break
            if len(vid) == 11 and title and vid not in seen:
                seen.add(vid)
                items.append(
                    {
                        "video_id": vid,
                        "title": title,
                        "artist": artist,
                        "duration": duration,
                        "source": "youtube",
                        "target": f"https://www.youtube.com/watch?v={vid}",
                        "thumbnail": f"https://i.ytimg.com/vi/{vid}/mqdefault.jpg",
                    }
                )

    return items


def fetch_youtube_related_tracks(video_id: str) -> tuple[List[Dict[str, Any]], bool]:
    """
    Fetch related YouTube tracks via lightweight Innertube /youtubei/v1/next (no API key, no yt-dlp).
    Cached in RAM per video_id (max 30 entries) so polling never re-hits YouTube.
    Returns (items, from_cache).
    """
    if not video_id or len(video_id) != 11:
        return [], False

    with _SUGGESTED_CACHE_LOCK:
        cached = _SUGGESTED_YT_CACHE.get(video_id)
        if cached is not None:
            _SUGGESTED_YT_CACHE.move_to_end(video_id)
            return list(cached), True

    url = "https://www.youtube.com/youtubei/v1/next"
    payload = {
        "context": {"client": {"clientName": "WEB", "clientVersion": "2.20240101.00.00"}},
        "videoId": video_id,
    }
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    }
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers)
    items: List[Dict[str, Any]] = []
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
            items = _parse_innertube_next_items(data)
    except (urllib.error.URLError, OSError, TimeoutError, json.JSONDecodeError) as exc:
        logger.debug("[display] Innertube /next suggested lookup skipped for %s: %s", video_id, exc)
        return [], False

    with _SUGGESTED_CACHE_LOCK:
        _SUGGESTED_YT_CACHE[video_id] = list(items)
        _SUGGESTED_YT_CACHE.move_to_end(video_id)
        while len(_SUGGESTED_YT_CACHE) > _SUGGESTED_CACHE_MAX:
            _SUGGESTED_YT_CACHE.popitem(last=False)

    return items, False


def _detect_image_mime(raw: bytes) -> str:
    """Detect image MIME type from magic header bytes."""
    if len(raw) >= 8 and raw[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if len(raw) >= 3 and raw[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return "image/webp"
    return ""


def extract_local_cover_art(audio_path: Path) -> tuple[bytes, str]:
    """
    Zero-disk cover art resolver for local audio files:
    1. Check sibling folder for cover.jpg / folder.jpg / cover.png (case-insensitive).
    2. Extract embedded artwork in memory via ffmpeg image2pipe.
    Returns (image_bytes, media_type) or (b"", "") if unavailable.
    """
    preferred_names = ("cover.jpg", "folder.jpg", "cover.png", "folder.png", "cover.jpeg", "front.jpg")
    try:
        parent = audio_path.parent
        if parent.is_dir():
            sibling_map = {entry.name.lower(): entry for entry in parent.iterdir() if entry.is_file()}
            for name in preferred_names:
                found = sibling_map.get(name)
                if found is not None and 0 < found.stat().st_size <= 10 * 1024 * 1024:
                    raw = found.read_bytes()
                    mime = _detect_image_mime(raw)
                    if mime:
                        return raw, mime
    except OSError:
        pass

    ffmpeg_bin = shutil.which("ffmpeg")
    if not ffmpeg_bin:
        return b"", ""

    for vcodec in ("copy", "mjpeg"):
        try:
            proc = subprocess.run(
                [
                    ffmpeg_bin,
                    "-nostdin",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    str(audio_path),
                    "-an",
                    "-vcodec",
                    vcodec,
                    "-frames:v",
                    "1",
                    "-f",
                    "image2pipe",
                    "-",
                ],
                capture_output=True,
                timeout=4,
                check=False,
                **_popen_group_kwargs(),
            )
            if proc.returncode == 0 and proc.stdout and len(proc.stdout) <= 10 * 1024 * 1024:
                mime = _detect_image_mime(proc.stdout)
                if mime:
                    return proc.stdout, mime
        except (OSError, subprocess.SubprocessError):
            break

    return b"", ""


def _dbfs_to_vu_norm(dbfs: float) -> int:
    """Map dBFS to 0..100 VU scale (-20..+3 dB) with -4 dB reference shift and soft-knee above -1 dB."""
    vu_db = dbfs + 10.0  # Calibrated so hot modern masters dance smoothly in -7..0 dB
    if vu_db > -1.0:
        vu_db = -1.0 + (vu_db + 1.0) * 0.45
    return int(round(max(0.0, min(23.0, vu_db + 20.0)) / 23.0 * 100.0))


def compute_wav_stereo_vu_envelope(
    wav_path: Path,
    hz: int = 10,
) -> tuple[List[int], List[int], List[List[int]], float]:
    """
    Compute real Stereo L/R RMS VU envelope (0..100 mapped to -20 dB..+3 dB VU)
    plus 8-band Goertzel spectral energy (0..100) for VFD Spectrum Analyzer,
    using Python stdlib only (wave + array('h') + math — Python 3.13+ safe).
    """
    left_env: List[int] = []
    right_env: List[int] = []
    bands_env: List[List[int]] = []
    duration_sec = 0.0

    with wave.open(str(wav_path), "rb") as wf:
        nchannels = wf.getnchannels()
        sampwidth = wf.getsampwidth()
        framerate = wf.getframerate()
        nframes = wf.getnframes()
        if sampwidth != 2 or framerate <= 0 or nchannels <= 0:
            return [], [], [], 0.0

        duration_sec = nframes / float(framerate)
        chunk_frames = max(1, int(round(framerate / float(hz))))
        need_swap = sys.byteorder != "little"
        # Stride by 8 frames (~5.5 kHz effective rate) for ultra-fast RMS within +-0.1 dB
        stride_frames = 8
        step = nchannels * stride_frames

        # 8-band Goertzel coefficients on a 64-sample window at effective_sr = framerate / 4 (~11,025 Hz)
        spec_stride = 4
        spec_step = nchannels * spec_stride
        spec_sr = framerate / float(spec_stride)
        spec_win = 64
        band_freqs = (70.0, 160.0, 340.0, 700.0, 1400.0, 2500.0, 3800.0, 5000.0)
        goertzel_coeffs = [2.0 * math.cos(2.0 * math.pi * f / spec_sr) for f in band_freqs]
        # Gentle perceptual tilt (slight high-frequency lift so VFD treble bars sparkle naturally)
        band_offsets = (8.0, 10.0, 12.0, 14.0, 16.0, 18.0, 20.0, 22.0)
        hann = [0.5 * (1.0 - math.cos(2.0 * math.pi * i / float(spec_win - 1))) for i in range(spec_win)]
        inv_scale = 1.0 / (32768.0 * (spec_win * 0.5))

        while True:
            raw = wf.readframes(chunk_frames)
            if not raw:
                break
            usable = len(raw) - (len(raw) % (sampwidth * nchannels))
            if usable <= 0:
                break
            samples = array.array("h")
            samples.frombytes(raw[:usable])
            if need_swap:
                samples.byteswap()

            left_slice = samples[0::step]
            if not left_slice:
                break
            n_l = len(left_slice)
            rms_l = math.sqrt(sum(x * x for x in left_slice) / float(n_l))
            norm_l = _dbfs_to_vu_norm(20.0 * math.log10(max(rms_l, 1.0) / 32768.0))
            left_env.append(norm_l)

            if nchannels >= 2:
                right_slice = samples[1::step]
                n_r = len(right_slice)
                if n_r > 0:
                    rms_r = math.sqrt(sum(x * x for x in right_slice) / float(n_r))
                    norm_r = _dbfs_to_vu_norm(20.0 * math.log10(max(rms_r, 1.0) / 32768.0))
                else:
                    norm_r = norm_l
                right_env.append(norm_r)
            else:
                right_env.append(norm_l)

            # Fast 64-sample windowed Goertzel across 8 logarithmic audio bands
            spec_raw = samples[0 : spec_win * spec_step : spec_step]
            if len(spec_raw) >= spec_win:
                w_samples = [spec_raw[i] * hann[i] for i in range(spec_win)]
                frame_bands: List[int] = []
                for idx_b, coeff in enumerate(goertzel_coeffs):
                    s1 = 0.0
                    s2 = 0.0
                    for x in w_samples:
                        s0 = x + coeff * s1 - s2
                        s2 = s1
                        s1 = s0
                    power = s1 * s1 + s2 * s2 - coeff * s1 * s2
                    mag = math.sqrt(max(power, 0.0)) * inv_scale
                    db_b = 20.0 * math.log10(max(mag, 1e-5)) + band_offsets[idx_b]
                    val_b = int(round(max(0.0, min(100.0, (db_b + 42.0) / 42.0 * 100.0))))
                    frame_bands.append(val_b)
                bands_env.append(frame_bands)
            else:
                avg_lr = (norm_l + right_env[-1]) // 2
                bands_env.append([avg_lr] * 8)

    return left_env, right_env, bands_env, duration_sec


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

    def __init__(
        self,
        session_id: str,
        track: Dict[str, Any],
        is_live: bool = False,
        normalize: bool = False,
    ) -> None:
        self.session_id = session_id
        self.track = track
        self.is_live = is_live
        self.normalize = normalize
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
        ]
        if self.normalize:
            hls_output_args.extend(["-af", LOUDNORM_FILTER])
        hls_output_args.extend([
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
        ])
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

    def __init__(
        self,
        job_id: int,
        track: Dict[str, Any],
        output_path: Path,
        role: str = "current",
        normalize: bool = False,
    ) -> None:
        self.job_id = job_id
        self.track = track
        self.output_path = output_path
        self.role = role
        self.normalize = normalize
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
                ]
                if self.normalize:
                    ffmpeg_cmd.extend(["-af", LOUDNORM_FILTER])
                ffmpeg_cmd.extend([
                    "-f",
                    "wav",
                    "-acodec",
                    "pcm_s16le",
                    "-ar",
                    "44100",
                    "-ac",
                    "2",
                    str(self.part_path),
                ])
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

                # Step 2: Convert seekable local audio file to 16-bit/44.1kHz WAV (optional EBU R128 loudnorm)
                ffmpeg_cmd = [
                    ffmpeg_bin,
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    str(raw_audio_path),
                    "-vn",
                ]
                if self.normalize:
                    ffmpeg_cmd.extend(["-af", LOUDNORM_FILTER])
                ffmpeg_cmd.extend([
                    "-f",
                    "wav",
                    "-acodec",
                    "pcm_s16le",
                    "-ar",
                    "44100",
                    "-ac",
                    "2",
                    str(self.part_path),
                ])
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
        self.normalize_mode: str = DEFAULT_NORMALIZE_MODE  # "off" | "yt_only" | "all"
        self.current_normalized: bool = False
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

        # /display in-RAM single-track caches (Stereo RMS VU envelope, 8-band spectrum & local cover art)
        self._vu_version_id: int = -1
        self._vu_ready: bool = False
        self._vu_hz: int = 10
        self._vu_duration: float = 0.0
        self._vu_left: List[int] = []
        self._vu_right: List[int] = []
        self._vu_bands: List[List[int]] = []
        self._cover_cache_key: str = ""
        self._cover_cache_bytes: bytes = b""
        self._cover_cache_mime: str = ""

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
            yt_vid = ""
            if self.current_track and self.current_track.get("source") == "youtube":
                yt_vid = extract_youtube_video_id(self.current_track.get("target", ""))
            return {
                "current_track": self.current_track,
                "youtube_video_id": yt_vid,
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
                "normalize_mode": self.normalize_mode,
                "current_normalized": bool(self.current_track and self.current_normalized),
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
                "active_output": cast_manager.get_active_output(),
                "web_enabled": cast_manager.is_web_enabled(),
                "active_cast_devices": cast_manager.get_active_cast_list(),
                "active_outputs_count": cast_manager.get_active_count(),
                "output_summary": cast_manager.get_output_summary(),
                "cast_name": cast_manager.get_active_name(),
                "cast_volume": cast_manager.get_volume(),
                "cast_available": PYCHROMECAST_AVAILABLE,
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

    def _clear_vu_cache_locked(self) -> None:
        self._vu_version_id = -1
        self._vu_ready = False
        self._vu_duration = 0.0
        self._vu_left = []
        self._vu_right = []
        self._vu_bands = []

    def _start_vu_analysis(self, version_id: int, wav_path: Path) -> None:
        """Compute Stereo L/R RMS VU + 8-band Goertzel spectrum in a non-blocking daemon thread."""
        with self._lock:
            self._vu_version_id = version_id
            self._vu_ready = False
            self._vu_duration = 0.0
            self._vu_left = []
            self._vu_right = []
            self._vu_bands = []

        def _worker() -> None:
            t0 = time.time()
            try:
                left, right, bands, dur = compute_wav_stereo_vu_envelope(wav_path, hz=10)
            except (OSError, wave.Error, ValueError) as exc:
                logger.warning("[display] VU envelope extraction skipped: %s", exc)
                return
            with self._lock:
                if self.track_version_id != version_id or self.stream_mode != "WAV":
                    return
                self._vu_version_id = version_id
                self._vu_ready = bool(left)
                self._vu_hz = 10
                self._vu_duration = dur
                self._vu_left = left
                self._vu_right = right
                self._vu_bands = bands
            logger.info("[display] Stereo VU + 8-band spectrum ready (%d pts in %.2fs)", len(left), time.time() - t0)

        threading.Thread(target=_worker, daemon=True).start()

    def get_display_vu(self) -> Dict[str, Any]:
        with self._lock:
            track = self.current_track
            yt_vid = extract_youtube_video_id(track.get("target", "")) if (track and track.get("source") == "youtube") else ""
            is_wav = bool(track and self.stream_mode == "WAV")
            ready = bool(is_wav and self._vu_ready and self._vu_version_id == self.track_version_id)
            return {
                "track_version_id": self.track_version_id,
                "mode": self.stream_mode if track else "",
                "hz": self._vu_hz,
                "duration": round(self._vu_duration if ready else self.duration, 2),
                "ready": ready,
                "left": list(self._vu_left) if ready else [],
                "right": list(self._vu_right) if ready else [],
                "bands": list(self._vu_bands) if ready else [],
                "youtube_video_id": yt_vid,
                "has_local_source": bool(track and track.get("source") == "local"),
            }

    def get_current_cover_bytes(self) -> tuple[bytes, str]:
        """Return RAM-cached cover art bytes + MIME for the current local track."""
        with self._lock:
            track = self.current_track
            if not track or track.get("source") != "local":
                return b"", ""
            cache_key = f"{track.get('id', '')}:{track.get('target', '')}"
            if self._cover_cache_key == cache_key:
                return self._cover_cache_bytes, self._cover_cache_mime
            rel_target = track.get("target", "")

        try:
            audio_path = resolve_local_audio_path(rel_target)
            img_bytes, mime = extract_local_cover_art(audio_path)
        except HTTPException:
            img_bytes, mime = b"", ""

        with self._lock:
            if self.current_track and f"{self.current_track.get('id', '')}:{self.current_track.get('target', '')}" == cache_key:
                self._cover_cache_key = cache_key
                self._cover_cache_bytes = img_bytes
                self._cover_cache_mime = mime
        return img_bytes, mime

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
                if self.status == "playing" and pos > 1.0:
                    self._playback_started_at = time.time() - pos
                    self._paused_total_sec = 0.0

    def update_cast_telemetry(
        self,
        pos: Optional[float] = None,
        dur: Optional[float] = None,
        ver: Optional[int] = None,
    ) -> None:
        """Update playback current_time & duration from active Google Cast device."""
        with self._lock:
            self._remote_last_seen = time.time()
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
                if self.status == "playing" and pos > 1.0:
                    self._playback_started_at = time.time() - pos
                    self._paused_total_sec = 0.0

    def on_output_switched_to_web(self) -> None:
        """Bump track_version_id if playing so /player immediately resumes after Cast handoff."""
        with self._lock:
            if self.current_track is not None and self.status == "playing" and self.stream_url:
                self.track_version_id += 1
                if self._vu_ready:
                    self._vu_version_id = self.track_version_id
                self.updated_at = time.time()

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
            state = self.get_state()
        if cast_manager.is_cast_active():
            cast_manager.seek(target)
        return state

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
        if cast_manager.is_cast_active():
            cast_manager.stop()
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
            self._clear_vu_cache_locked()
            self.track_version_id += 1
            self.updated_at = time.time()
        _cleanup_old_wav_files(keep_paths=None, keep_prefixes=None)

    def shutdown_all(self) -> None:
        self._watchdog_stop.set()
        self._prebuffer_wakeup.set()
        cast_manager.shutdown()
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
                        with self._lock:
                            norm_this = should_normalize_track(target_track, self.normalize_mode)
                        job = WavRenderJob(
                            job_id=seq,
                            track=target_track,
                            output_path=out_path,
                            role="queue",
                            normalize=norm_this,
                        )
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
        self.current_normalized = should_normalize_track(track, self.normalize_mode)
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
                promoted_ver = self.track_version_id
                s_mode = self.stream_mode
                s_url = self.stream_url
            logger.info("0-Second Promotion from Queue Pre-buffer: %s -> %s", track["title"], promoted_path.name)
            self._start_vu_analysis(promoted_ver, promoted_path)
            cast_manager.notify_track_ready(track, s_mode, s_url, promoted_ver)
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
                    handed_ver = self.track_version_id
                    promoted = True
                else:
                    handed_ver = -1
                    final_path = None
                    promoted = False
            if promoted and final_path is not None:
                logger.info("In-Flight Handoff Complete: %s", track["title"])
                self._start_vu_analysis(handed_ver, final_path)
                cast_manager.notify_track_ready(track, "WAV", "/stream/current.wav", handed_ver)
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
            hls_norm = should_normalize_track(track, self.normalize_mode)
            hls_job = HlsStreamJob(
                session_id=uuid.uuid4().hex[:12],
                track=track,
                is_live=bool(probe["is_live"]),
                normalize=hls_norm,
            )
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
                self.current_normalized = hls_norm
                self.stream_url = f"/stream/hls/{hls_job.session_id}/index.m3u8"
                self._ready_wav_path = None
                self._reset_playback_timer_locked(None)
                if probe.get("duration_sec"):
                    self.duration = float(probe["duration_sec"])
                self.status = "playing"
                self.last_error = ""
                self.track_version_id += 1
                self.updated_at = time.time()
                hls_ver = self.track_version_id
                hls_url = self.stream_url
            cast_manager.notify_track_ready(track, "HLS-AAC", hls_url, hls_ver)
            self._cleanup_safe()
            self._sync_next_prebuffer()
            return

        # WAV render with transparent 1x auto-retry for transient YouTube hiccups (skip double-hammer on bot-check)
        max_attempts = 2 if track["source"] == "youtube" else 1
        ready_path: Optional[Path] = None
        last_exc: Optional[Exception] = None

        with self._lock:
            cur_norm = should_normalize_track(track, self.normalize_mode)
        for attempt in range(1, max_attempts + 1):
            out_path = TEMP_WAV_DIR / f"current_{tid}_{seq}_{attempt}.wav"
            job = WavRenderJob(
                job_id=seq,
                track=track,
                output_path=out_path,
                role="current",
                normalize=cur_norm,
            )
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
            self.current_normalized = cur_norm
            self.stream_url = "/stream/current.wav"
            self.status = "playing"
            self.last_error = ""
            self.track_version_id += 1
            self._reset_playback_timer_locked(ready_path)
            self.updated_at = time.time()
            ready_ver = self.track_version_id

        self._start_vu_analysis(ready_ver, ready_path)
        cast_manager.notify_track_ready(track, "WAV", "/stream/current.wav", ready_ver)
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

    def add_queue_front(self, payload: TrackPayload) -> tuple[Dict[str, Any], str, Dict[str, Any]]:
        """Play immediately if idle/error, otherwise insert at queue[0] (play next)."""
        track = self._make_track_dict(payload)
        start_now = False
        with self._lock:
            if self.current_track is None and self.status in ("idle", "error"):
                start_now = True
            else:
                self.queue.insert(0, track)
                self.updated_at = time.time()
        if start_now:
            self._activate_track(track)
            return self.get_state(), "playing_now", track
        self._sync_next_prebuffer()
        return self.get_state(), "queued_next", track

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
                    if self._vu_ready:
                        self._vu_version_id = self.track_version_id
                    self._reset_playback_timer_locked(self._ready_wav_path)
                    self.updated_at = time.time()
                    rep_ver = self.track_version_id
                    rep_track = self.current_track
                    logger.info("Repeat-1 replaying cached WAV: %s", self.current_track["title"])
                    cast_manager.notify_track_ready(rep_track, "WAV", "/stream/current.wav", rep_ver)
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

    def cycle_normalize_mode(self) -> Dict[str, Any]:
        """Cycle loudness normalization mode: off -> yt_only -> all -> off."""
        with self._lock:
            idx = NORMALIZE_MODES.index(self.normalize_mode) if self.normalize_mode in NORMALIZE_MODES else 0
            self.normalize_mode = NORMALIZE_MODES[(idx + 1) % len(NORMALIZE_MODES)]
            self.updated_at = time.time()
            new_mode = self.normalize_mode
        logger.info("Volume Normalize mode switched -> %s (-14 LUFS EBU R128)", new_mode)
        # Re-buffer upcoming queue tracks cleanly with the new normalize setting
        self.cancel_next_prebuffer()
        self._sync_next_prebuffer()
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
        elif cast_manager.is_cast_active():
            if self.status == "paused":
                cast_manager.pause()
            elif self.status == "playing":
                cast_manager.resume()
        return self.get_state()

    def stop(self) -> Dict[str, Any]:
        if cast_manager.is_cast_active():
            cast_manager.stop()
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
            self._clear_vu_cache_locked()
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
# Lightweight Google Cast Manager (Optional pychromecast — Non-Blocking mDNS)
# ---------------------------------------------------------------------------
class CastManager:
    """Thread-safe Multi-Output Broadcast Hub: simultaneous Web Player (Dock) + N Google Cast Speakers."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._devices: Dict[str, Dict[str, Any]] = {}
        self._web_enabled: bool = True
        self._active_casts: Dict[str, Any] = {}  # uuid -> connected Chromecast
        self._active_names: Dict[str, str] = {}  # uuid -> friendly_name
        self._volumes: Dict[str, float] = {}  # uuid -> 0.0..1.0
        self._scanning: bool = False
        self._last_scan_at: Optional[float] = None
        self._last_cast_version_id: int = -1
        self._last_finished_version_id: int = -1
        self._poll_stop = threading.Event()
        self._poll_thread: Optional[threading.Thread] = None

    def is_web_enabled(self) -> bool:
        with self._lock:
            return self._web_enabled

    def is_cast_active(self) -> bool:
        with self._lock:
            return len(self._active_casts) > 0

    def get_active_count(self) -> int:
        with self._lock:
            return (1 if self._web_enabled else 0) + len(self._active_casts)

    def get_active_output(self) -> str:
        with self._lock:
            n_cast = len(self._active_casts)
            if n_cast == 0:
                return "web" if self._web_enabled else "none"
            if self._web_enabled or n_cast > 1:
                return "multi"
            return next(iter(self._active_casts.keys()))

    def get_active_name(self) -> str:
        with self._lock:
            names = list(self._active_names.values())
            if not names:
                return "Web Player (Dock)" if self._web_enabled else "Muted"
            if len(names) == 1 and not self._web_enabled:
                return names[0]
            return self.get_output_summary()

    def get_output_summary(self) -> str:
        with self._lock:
            n_cast = len(self._active_casts)
            if self._web_enabled and n_cast == 0:
                return "Web Dock"
            if not self._web_enabled and n_cast == 0:
                return "Muted (0)"
            if not self._web_enabled and n_cast == 1:
                return next(iter(self._active_names.values()))
            if self._web_enabled and n_cast >= 1:
                return f"Broadcast ({1 + n_cast})"
            return f"Cast ({n_cast})"

    def get_volume(self) -> float:
        with self._lock:
            if not self._active_casts:
                return 0.5
            vols = [self._volumes.get(uid, 0.5) for uid in self._active_casts]
            return round(sum(vols) / float(len(vols)), 2)

    def get_active_cast_list(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [
                {
                    "uuid": uid,
                    "name": self._active_names.get(uid, "Cast"),
                    "volume": round(self._volumes.get(uid, 0.5), 2),
                }
                for uid in self._active_casts
            ]

    def get_devices_info(self) -> Dict[str, Any]:
        with self._lock:
            dev_list = [
                {
                    "uuid": d["uuid"],
                    "name": d["name"],
                    "model_name": d["model_name"],
                    "host": d["host"],
                    "enabled": d["uuid"] in self._active_casts,
                    "volume": round(self._volumes.get(d["uuid"], 0.5), 2),
                }
                for d in sorted(self._devices.values(), key=lambda x: x["name"].lower())
            ]
            return {
                "available": PYCHROMECAST_AVAILABLE,
                "scanning": self._scanning,
                "last_scan_at": int(self._last_scan_at * 1000) if self._last_scan_at else None,
                "web_enabled": self._web_enabled,
                "active_output": self.get_active_output(),
                "active_name": self.get_active_name(),
                "output_summary": self.get_output_summary(),
                "active_outputs_count": self.get_active_count(),
                "active_cast_devices": self.get_active_cast_list(),
                "volume": self.get_volume(),
                "devices": dev_list,
            }

    def scan_async(self, timeout: float = 3.5) -> bool:
        """Trigger non-blocking mDNS scan via CastBrowser (v14 API) in a daemon thread."""
        if not PYCHROMECAST_AVAILABLE:
            return False
        with self._lock:
            if self._scanning:
                return False
            self._scanning = True

        def _worker() -> None:
            browser = None
            zconf = None
            try:
                logger.info("[cast] Scanning LAN for Google Cast speakers (timeout=%.1fs)...", timeout)
                zconf = _zeroconf.Zeroconf()
                listener = SimpleCastListener()
                browser = CastBrowser(listener, zconf)
                browser.start_discovery()
                time.sleep(max(1.5, float(timeout)))
                raw_devices = dict(browser.devices)

                found: Dict[str, Dict[str, Any]] = {}
                for uid_obj, info in raw_devices.items():
                    uid_str = str(uid_obj)
                    host = str(getattr(info, "host", "") or "")
                    port = int(getattr(info, "port", 8009) or 8009)
                    if not host:
                        continue
                    found[uid_str] = {
                        "uuid": uid_str,
                        "uuid_obj": uid_obj,
                        "name": str(getattr(info, "friendly_name", "") or "Cast Device"),
                        "model_name": str(getattr(info, "model_name", "") or "Google Cast"),
                        "host": host,
                        "port": port,
                    }

                with self._lock:
                    for active_uid in list(self._active_casts.keys()):
                        if active_uid not in found and active_uid in self._devices:
                            found[active_uid] = self._devices[active_uid]
                    self._devices = found
                    self._last_scan_at = time.time()
                logger.info("[cast] Scan complete: %d Cast device(s) found.", len(found))
            except Exception as exc:
                logger.warning("[cast] mDNS scan warning: %s", exc)
            finally:
                if browser is not None:
                    try:
                        browser.stop_discovery()
                    except Exception as exc:
                        logger.debug("[cast] stop_discovery warning: %s", exc)
                if zconf is not None:
                    try:
                        zconf.close()
                    except Exception as exc:
                        logger.debug("[cast] zeroconf close warning: %s", exc)
                with self._lock:
                    self._scanning = False

        threading.Thread(target=_worker, daemon=True).start()
        return True

    def _start_poll_thread_locked(self) -> None:
        if self._poll_thread is not None and self._poll_thread.is_alive():
            return
        self._poll_stop.clear()
        self._poll_thread = threading.Thread(target=self._cast_poll_loop, daemon=True)
        self._poll_thread.start()

    def _stop_poll_thread(self) -> None:
        self._poll_stop.set()

    def _cast_poll_loop(self) -> None:
        """Lightweight 1.2s status sync for Cast volumes, VU/VFD clock & FINISHED auto-advance."""
        while not self._poll_stop.wait(1.2):
            with self._lock:
                casts_snapshot = list(self._active_casts.items())
                ver = self._last_cast_version_id
                web_on = self._web_enabled
            if not casts_snapshot:
                return

            primary_synced = False
            all_finished = True
            any_seen_status = False

            for uid, cc in casts_snapshot:
                try:
                    c_status = getattr(cc, "status", None)
                    if c_status is not None and getattr(c_status, "volume_level", None) is not None:
                        with self._lock:
                            self._volumes[uid] = float(c_status.volume_level)

                    mc = cc.media_controller
                    ms = getattr(mc, "status", None)
                    if ms is None:
                        all_finished = False
                        continue
                    any_seen_status = True
                    p_state = str(getattr(ms, "player_state", "") or "").upper()
                    idle_reason = str(getattr(ms, "idle_reason", "") or "").upper()
                    cur_t = getattr(ms, "adjusted_current_time", None)
                    if cur_t is None:
                        cur_t = getattr(ms, "current_time", None)
                    dur = getattr(ms, "duration", None)

                    if p_state in ("PLAYING", "PAUSED", "BUFFERING"):
                        all_finished = False
                        # Use primary Cast clock when Web Player is off (or offline)
                        if not primary_synced and (not web_on or not dock_state.get_state().get("player_online")):
                            primary_synced = True
                            dock_state.update_cast_telemetry(
                                pos=float(cur_t) if cur_t is not None else None,
                                dur=float(dur) if dur is not None else None,
                                ver=ver if ver > 0 else None,
                            )
                    elif not (p_state == "IDLE" and idle_reason == "FINISHED"):
                        all_finished = False
                except Exception as exc:
                    all_finished = False
                    logger.debug("[cast] Poll sync warning (%s): %s", uid, exc)

            # Auto-advance when Web Player isn't driving playback and all active Casts finished
            if any_seen_status and all_finished and ver > 0 and (not web_on or not dock_state.get_state().get("player_online")):
                should_advance = False
                with self._lock:
                    if self._last_finished_version_id != ver and self._last_cast_version_id == ver:
                        self._last_finished_version_id = ver
                        should_advance = True
                if should_advance:
                    logger.info("[cast] All active Cast speaker(s) reported FINISHED (ver=%s) — auto-advancing.", ver)
                    dock_state.handle_track_ended(ver)

    def _disconnect_cc(self, cc: Optional[Any], quit_app: bool = True) -> None:
        if cc is None:
            return
        if quit_app:
            try:
                cc.quit_app()
            except Exception as exc:
                logger.debug("[cast] quit_app warning: %s", exc)
        try:
            cc.disconnect(timeout=3.0)
        except Exception as exc:
            logger.debug("[cast] disconnect warning: %s", exc)

    def _cast_single_play(
        self,
        cc: Any,
        name: str,
        track: Dict[str, Any],
        stream_mode: str,
        stream_url: str,
        track_version_id: int,
        start_time: float = 0.0,
    ) -> None:
        try:
            lan_ip = detect_lan_ip()
            full_url = f"http://{lan_ip}:{PORT}{stream_url}?t={int(time.time() * 1000)}&v={track_version_id}"
            if stream_mode == "HLS-AAC":
                content_type = "application/x-mpegURL"
            elif stream_mode == "MP3-320":
                content_type = "audio/mpeg"
            else:
                content_type = "audio/wav"

            title = track.get("title") or "Untitled"
            artist = track.get("artist") or ""
            thumb: Optional[str] = None
            if track.get("source") == "youtube":
                vid = extract_youtube_video_id(track.get("target", ""))
                if vid:
                    thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
            elif track.get("source") == "local":
                thumb = f"http://{lan_ip}:{PORT}/api/display/cover?v={track_version_id}"

            kwargs: Dict[str, Any] = {
                "title": title,
                "thumb": thumb,
                "metadata": {"metadataType": 3, "title": title, "artist": artist},
            }
            if stream_mode == "WAV" and start_time > 1.0:
                kwargs["current_time"] = float(start_time)

            mc = cc.media_controller
            mc.play_media(full_url, content_type, **kwargs)
            mc.block_until_active(timeout=8.0)
            logger.info("[cast] Broadcasting on %s: %s (%s)", name, title, content_type)
        except Exception as exc:
            logger.warning("[cast] Failed to broadcast on %s: %s", name, exc)

    def toggle_output(self, target: str, enabled: bool) -> Dict[str, Any]:
        """Enable or disable a specific output ('web' or '<cast_uuid>') for simultaneous multi-zone broadcasting."""
        cleaned = (target or "web").strip()
        if cleaned.lower() == "web":
            with self._lock:
                prev = self._web_enabled
                self._web_enabled = bool(enabled)
            if self._web_enabled and not prev:
                dock_state.on_output_switched_to_web()
            logger.info("[cast] Output 'Web Player (Dock)' -> %s", "ON" if self._web_enabled else "OFF")
            return self.get_devices_info()

        if not PYCHROMECAST_AVAILABLE:
            raise HTTPException(status_code=503, detail="pychromecast is not installed on this server.")

        if not enabled:
            with self._lock:
                old_cc = self._active_casts.pop(cleaned, None)
                old_name = self._active_names.pop(cleaned, cleaned)
                still_any = len(self._active_casts) > 0
            if not still_any:
                self._stop_poll_thread()
            self._disconnect_cc(old_cc, quit_app=True)
            logger.info("[cast] Disabled Cast output -> %s", old_name)
            return self.get_devices_info()

        # Enable this Cast speaker
        with self._lock:
            if cleaned in self._active_casts:
                return self.get_devices_info()
            entry = self._devices.get(cleaned)
        if entry is None:
            raise HTTPException(status_code=404, detail="Cast speaker not found. Click Scan and try again.")

        try:
            cc = pychromecast.get_chromecast_from_host(
                (
                    entry["host"],
                    entry.get("port", 8009),
                    entry["uuid_obj"],
                    entry.get("model_name"),
                    entry.get("name"),
                ),
                tries=2,
                timeout=6.0,
            )
            cc.wait(timeout=8.0)
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"Could not connect to {entry['name']}: {exc}") from exc

        vol = 0.5
        c_status = getattr(cc, "status", None)
        if c_status is not None and getattr(c_status, "volume_level", None) is not None:
            vol = float(c_status.volume_level)

        with self._lock:
            self._active_casts[cleaned] = cc
            self._active_names[cleaned] = entry["name"]
            self._volumes[cleaned] = vol
            self._start_poll_thread_locked()

        logger.info("[cast] Enabled Cast output -> %s (%s:%s)", entry["name"], entry["host"], entry.get("port", 8009))

        # Join currently playing broadcast immediately!
        st = dock_state.get_state()
        if st.get("current_track") and st.get("status") == "playing" and st.get("stream_url"):
            with self._lock:
                self._last_cast_version_id = st["track_version_id"]
                self._last_finished_version_id = -1
            threading.Thread(
                target=self._cast_single_play,
                args=(
                    cc,
                    entry["name"],
                    st["current_track"],
                    st["stream_mode"],
                    st["stream_url"],
                    st["track_version_id"],
                    float(st.get("current_time") or 0.0),
                ),
                daemon=True,
            ).start()
        return self.get_devices_info()

    def select_output(self, target: str) -> Dict[str, Any]:
        """Legacy exclusive-select wrapper (enables target and disables all other outputs)."""
        cleaned = (target or "web").strip()
        if cleaned.lower() == "web":
            with self._lock:
                active_ids = list(self._active_casts.keys())
            for uid in active_ids:
                self.toggle_output(uid, False)
            return self.toggle_output("web", True)

        self.toggle_output(cleaned, True)
        with self._lock:
            other_ids = [uid for uid in list(self._active_casts.keys()) if uid != cleaned]
        for uid in other_ids:
            self.toggle_output(uid, False)
        return self.toggle_output("web", False)

    def notify_track_ready(
        self,
        track: Dict[str, Any],
        stream_mode: str,
        stream_url: str,
        track_version_id: int,
    ) -> None:
        """Fan out direct LAN audio stream in parallel to ALL ticked Google Cast speakers!"""
        with self._lock:
            targets = [(cc, self._active_names.get(uid, "Cast")) for uid, cc in self._active_casts.items()]
            if not targets or not stream_url:
                return
            self._last_cast_version_id = track_version_id
            self._last_finished_version_id = -1

        for cc, name in targets:
            threading.Thread(
                target=self._cast_single_play,
                args=(cc, name, track, stream_mode, stream_url, track_version_id, 0.0),
                daemon=True,
            ).start()

    def _fanout_mc(self, method: str, *args: Any) -> None:
        with self._lock:
            ccs = list(self._active_casts.values())
        for cc in ccs:
            threading.Thread(target=self._safe_mc, args=(cc, method, *args), daemon=True).start()

    def pause(self) -> None:
        self._fanout_mc("pause")

    def resume(self) -> None:
        self._fanout_mc("play")

    def stop(self) -> None:
        with self._lock:
            self._last_cast_version_id = -1
        self._fanout_mc("stop")

    def seek(self, position: float) -> None:
        self._fanout_mc("seek", position)

    def _safe_mc(self, cc: Any, method: str, *args: Any) -> None:
        try:
            getattr(cc.media_controller, method)(*args)
        except Exception as exc:
            logger.debug("[cast] media_controller.%s warning: %s", method, exc)

    def set_volume(self, level: float, target: Optional[str] = None) -> Dict[str, Any]:
        clamped = max(0.0, min(1.0, float(level)))
        with self._lock:
            if not self._active_casts:
                raise HTTPException(status_code=400, detail="No Google Cast output is currently active.")
            if target:
                cc = self._active_casts.get(target)
                if cc is None:
                    raise HTTPException(status_code=404, detail="Cast speaker is not active.")
                pairs = [(target, cc)]
            else:
                pairs = list(self._active_casts.items())
            for uid, _ in pairs:
                self._volumes[uid] = clamped

        for uid, cc in pairs:
            try:
                cc.set_volume(clamped)
            except Exception as exc:
                logger.warning("[cast] set_volume warning (%s): %s", uid, exc)
        return {"volume": round(clamped, 2), "target": target or "all", "active_cast_devices": self.get_active_cast_list()}

    def shutdown(self) -> None:
        self._stop_poll_thread()
        with self._lock:
            ccs = list(self._active_casts.values())
            self._active_casts.clear()
            self._active_names.clear()
        for cc in ccs:
            self._disconnect_cc(cc, quit_app=True)


cast_manager = CastManager()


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
    cast_manager.scan_async(timeout=3.5)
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
    is_player_req = (client == "player") or (pos is not None or dur is not None)
    if client == "player":
        dock_state.record_player_heartbeat(armed=bool(armed))
    elif pos is not None or dur is not None:
        dock_state.record_player_heartbeat(armed=True)
    else:
        dock_state.record_remote_heartbeat()

    if (pos is not None or dur is not None) and cast_manager.is_web_enabled():
        dock_state.update_player_telemetry(pos=pos, dur=dur, ver=ver)

    state = dock_state.get_state()
    # Park /player silently in keep-alive ONLY when Web Player output is unticked!
    if is_player_req and not cast_manager.is_web_enabled():
        state = {
            **state,
            "status": "idle",
            "is_playing": False,
            "stream_url": "",
        }
    return JSONResponse(content=state, headers=NO_CACHE_HEADERS)


@app.get("/api/cast/devices")
async def get_cast_devices() -> JSONResponse:
    return JSONResponse(content=cast_manager.get_devices_info(), headers=NO_CACHE_HEADERS)


@app.post("/api/cast/scan")
async def scan_cast_devices() -> JSONResponse:
    started = cast_manager.scan_async(timeout=3.5)
    info = cast_manager.get_devices_info()
    info["scan_started"] = started
    return JSONResponse(content=info, headers=NO_CACHE_HEADERS)


@app.post("/api/cast/toggle")
async def toggle_cast_output(req: CastToggleRequest) -> JSONResponse:
    info = await asyncio.to_thread(cast_manager.toggle_output, req.target, req.enabled)
    return JSONResponse(content={**info, "state": dock_state.get_state()}, headers=NO_CACHE_HEADERS)


@app.post("/api/cast/select")
async def select_cast_output(req: CastSelectRequest) -> JSONResponse:
    info = await asyncio.to_thread(cast_manager.select_output, req.target)
    return JSONResponse(content={**info, "state": dock_state.get_state()}, headers=NO_CACHE_HEADERS)


@app.post("/api/cast/volume")
async def set_cast_volume(req: CastVolumeRequest) -> JSONResponse:
    res = await asyncio.to_thread(cast_manager.set_volume, req.level, req.target)
    return JSONResponse(content={**res, "active_output": cast_manager.get_active_output()}, headers=NO_CACHE_HEADERS)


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
    elif action == "cycle_normalize":
        state = dock_state.cycle_normalize_mode()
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
  .output-pill {
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 0.04em;
    padding: 4px 9px;
    border-radius: 999px;
    white-space: nowrap;
    background: rgba(255, 255, 255, 0.06);
    color: var(--text);
    border: 1px solid var(--border);
    cursor: pointer;
  }
  .output-pill.cast-on {
    background: rgba(56, 189, 248, 0.16);
    color: #7dd3fc;
    border-color: rgba(56, 189, 248, 0.48);
  }
  .cast-vol-row {
    max-width: 760px;
    margin: 6px auto 0;
    display: none;
    align-items: center;
    gap: 10px;
    padding: 5px 10px;
    border-radius: 9px;
    background: rgba(56, 189, 248, 0.09);
    border: 1px solid rgba(56, 189, 248, 0.28);
  }
  .cast-vol-label {
    font-size: 11px;
    font-weight: 700;
    color: #7dd3fc;
    white-space: nowrap;
  }
  .cast-modal-backdrop {
    position: fixed;
    inset: 0;
    z-index: 80;
    background: rgba(0, 0, 0, 0.72);
    backdrop-filter: blur(6px);
    display: none;
    align-items: center;
    justify-content: center;
    padding: 16px;
  }
  .cast-modal-backdrop.open {
    display: flex;
  }
  .cast-modal {
    width: 100%;
    max-width: 390px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 16px;
    padding: 16px;
    box-shadow: 0 24px 60px rgba(0, 0, 0, 0.7);
  }
  .cast-modal-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 12px;
  }
  .cast-modal-title {
    font-size: 14px;
    font-weight: 700;
    color: var(--text);
  }
  .cast-dev-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
    margin-bottom: 12px;
  }
  .cast-dev-btn {
    width: 100%;
    text-align: left;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 10px 12px;
    border-radius: 10px;
    background: var(--surface-2);
    border: 1px solid var(--border);
    color: var(--text);
    cursor: pointer;
    font-size: 13px;
    font-weight: 600;
  }
  .cast-dev-btn.active {
    border-color: #38bdf8;
    background: rgba(56, 189, 248, 0.14);
    color: #e0f2fe;
  }
  .cast-check {
    width: 18px;
    height: 18px;
    border-radius: 5px;
    border: 1.5px solid var(--border);
    background: rgba(0, 0, 0, 0.4);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: 12px;
    font-weight: 800;
    color: transparent;
    flex-shrink: 0;
  }
  .cast-dev-btn.active .cast-check {
    border-color: #38bdf8;
    background: #0284c7;
    color: #ffffff;
  }
  .cast-dev-vol-inline {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px 10px 8px;
    margin-top: -4px;
    border-radius: 0 0 10px 10px;
    background: rgba(56, 189, 248, 0.08);
    border: 1px solid rgba(56, 189, 248, 0.28);
    border-top: none;
    font-size: 11px;
    color: #7dd3fc;
  }
  .cast-dev-vol-inline input[type="range"] {
    flex: 1;
    accent-color: #38bdf8;
  }
  .cast-dev-sub {
    font-size: 11px;
    font-weight: 500;
    color: var(--muted);
    margin-top: 2px;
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
  .btn-norm {
    background: rgba(255, 255, 255, 0.05);
    border: 1px solid var(--border);
    color: var(--muted);
    padding: 7px 10px;
    font-size: 11px;
    font-weight: 700;
    border-radius: 9px;
    cursor: pointer;
    white-space: nowrap;
    flex-shrink: 0;
  }
  .btn-norm.yt {
    background: rgba(168, 85, 247, 0.16);
    border-color: rgba(168, 85, 247, 0.48);
    color: #d8b4fe;
  }
  .btn-norm.all {
    background: rgba(245, 158, 11, 0.16);
    border-color: rgba(245, 158, 11, 0.5);
    color: #fcd34d;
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
      <button id="btnRemoteOutput" class="output-pill" type="button" onclick="openRemoteCastModal()">&#128266; Dock &#9662;</button>
      <span id="dockLinkPill" class="dock-link-pill">&#9888; Dock Offline</span>
      <span id="dockStatusBadge" class="status-badge">IDLE</span>
    </div>
  </div>
</header>

<div id="castModalBackdrop" class="cast-modal-backdrop" onclick="if(event.target===this) closeRemoteCastModal()">
  <div class="cast-modal">
    <div class="cast-modal-head">
      <span class="cast-modal-title">&#128225; Audio Output Target</span>
      <div style="display:flex;gap:6px;">
        <button id="btnRemoteCastScan" class="btn btn-sm" type="button" onclick="scanRemoteCast()">&#8635; Scan</button>
        <button class="btn btn-ghost btn-sm" type="button" onclick="closeRemoteCastModal()">&#10005;</button>
      </div>
    </div>
    <div id="remoteCastList" class="cast-dev-list"></div>
  </div>
</div>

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
      <button id="btnNormalize" class="btn-norm yt" type="button" onclick="sendCmd({ action: 'cycle_normalize' })" title="EBU R128 Volume Normalization (-14 LUFS)">&#128266; Norm: YT</button>
      <button id="btnSaveTrack" class="btn-save" type="button" onclick="saveCurrentTrack()" style="display:none;">&#128190; Save</button>
    </div>
    <div class="np-controls">
      <button id="btnPlayPause" class="btn btn-primary" type="button" onclick="sendCmd({ action: 'toggle_play' })">Play</button>
      <button class="btn" type="button" onclick="sendCmd({ action: 'skip' })">Next &#9197;</button>
      <button id="btnRepeatOne" class="btn" type="button" onclick="sendCmd({ action: 'toggle_repeat_one' })">&#128258; Repeat 1</button>
      <button class="btn btn-ghost" type="button" onclick="sendCmd({ action: 'stop' })">Stop</button>
    </div>
  </div>
  <div id="castVolRow" class="cast-vol-row">
    <span class="cast-vol-label">&#128266; Cast Vol</span>
    <input id="castVolSlider" class="seek-slider" type="range" min="0" max="100" step="1" value="50">
    <span id="castVolText" class="time-text">50%</span>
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
  let isCastVolDragging = false;
  let castVolLockUntil = 0;

  (function initCastVolumeSlider() {
    const slider = document.getElementById("castVolSlider");
    const txt = document.getElementById("castVolText");
    if (!slider) return;
    const startD = () => { isCastVolDragging = true; };
    const endD = () => { setTimeout(() => { isCastVolDragging = false; }, 120); };
    slider.addEventListener("pointerdown", startD);
    slider.addEventListener("touchstart", startD, { passive: true });
    slider.addEventListener("mousedown", startD);
    slider.addEventListener("pointercancel", endD);
    slider.addEventListener("touchend", endD, { passive: true });
    slider.addEventListener("input", () => {
      isCastVolDragging = true;
      if (txt) txt.textContent = `${slider.value}%`;
    });
    slider.addEventListener("change", async () => {
      isCastVolDragging = false;
      castVolLockUntil = Date.now() + 2000;
      const lvl = Math.max(0, Math.min(1, parseFloat(slider.value) / 100));
      try {
        await fetch("/api/cast/volume", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ level: lvl })
        });
      } catch (e) {
        showToast("Cast volume failed");
      }
    });
  })();

  let remoteCastScanTimer = null;
  let remoteWaitingScanFinish = false;

  async function refreshRemoteCastList() {
    const list = document.getElementById("remoteCastList");
    if (!list) return;
    clearTimeout(remoteCastScanTimer);
    try {
      const res = await fetch("/api/cast/devices?_=" + Date.now(), { cache: "no-store" });
      if (!res.ok) return;
      const data = await res.json();
      const webOn = data.web_enabled !== false;
      const scanBtn = document.getElementById("btnRemoteCastScan");
      if (scanBtn) {
        scanBtn.disabled = !!data.scanning;
        scanBtn.innerHTML = data.scanning ? "Scanning..." : "&#8635; Scan";
      }
      list.innerHTML = "";
      const webBtn = document.createElement("button");
      webBtn.type = "button";
      webBtn.className = "cast-dev-btn" + (webOn ? " active" : "");
      webBtn.innerHTML = `<div style="display:flex;align-items:center;gap:10px;"><span class="cast-check">&#10003;</span><div><div>&#128266; Web Player (30-Pin Dock)</div><div class="cast-dev-sub">iPhone 4s / Safari /player</div></div></div>`;
      webBtn.onclick = () => toggleRemoteOutput("web", !webOn);
      list.appendChild(webBtn);

      if (!data.available) {
        const note = document.createElement("div");
        note.className = "empty";
        note.style.padding = "12px";
        note.textContent = "pychromecast not installed on host server.";
        list.appendChild(note);
        return;
      }

      const devs = data.devices || [];
      if (!devs.length) {
        const note = document.createElement("div");
        note.className = "empty";
        note.style.padding = "12px";
        note.textContent = data.scanning ? "Scanning LAN for Google Cast speakers..." : "No Google Cast speakers found. Tap Scan.";
        list.appendChild(note);
      } else {
        devs.forEach((d) => {
          const isOn = !!d.enabled;
          const wrap = document.createElement("div");
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "cast-dev-btn" + (isOn ? " active" : "");
          if (isOn) btn.style.borderRadius = "10px 10px 0 0";
          btn.innerHTML = `<div style="display:flex;align-items:center;gap:10px;"><span class="cast-check">&#10003;</span><div><div>&#128225; ${escapeHtml(d.name)}</div><div class="cast-dev-sub">${escapeHtml(d.model_name)} &middot; ${escapeHtml(d.host)}</div></div></div>`;
          btn.onclick = () => toggleRemoteOutput(d.uuid, !isOn, d.name);
          wrap.appendChild(btn);

          if (isOn) {
            const volDiv = document.createElement("div");
            volDiv.className = "cast-dev-vol-inline";
            const pct = Math.round((typeof d.volume === "number" ? d.volume : 0.5) * 100);
            volDiv.innerHTML = `<span>Vol</span><input type="range" min="0" max="100" step="1" value="${pct}"><span style="min-width:30px;text-align:right;">${pct}%</span>`;
            const sl = volDiv.querySelector("input");
            const lbl = volDiv.querySelectorAll("span")[1];
            sl.oninput = () => { lbl.textContent = `${sl.value}%`; };
            sl.onchange = () => setCastSpeakerVol(d.uuid, parseFloat(sl.value) / 100);
            wrap.appendChild(volDiv);
          }
          list.appendChild(wrap);
        });
      }

      const tipNote = document.createElement("div");
      tipNote.className = "cast-dev-sub";
      tipNote.style.padding = "4px 2px 0";
      tipNote.textContent = "Tick multiple outputs for multi-zone broadcast (use Google Home Speaker Groups for same-room sync).";
      list.appendChild(tipNote);

      const metaNote = document.createElement("div");
      metaNote.className = "cast-dev-sub";
      metaNote.style.textAlign = "right";
      metaNote.style.padding = "2px 4px 0";
      if (data.scanning) {
        metaNote.textContent = "Scanning LAN (~3.5s)...";
        remoteCastScanTimer = setTimeout(refreshRemoteCastList, 800);
      } else {
        const tStr = data.last_scan_at ? new Date(data.last_scan_at).toLocaleTimeString() : "";
        metaNote.textContent = `Active: ${data.output_summary || "Web Dock"} · Found ${devs.length} Cast${tStr ? " · " + tStr : ""}`;
        if (remoteWaitingScanFinish) {
          remoteWaitingScanFinish = false;
          showToast(devs.length ? `Found ${devs.length} Cast speaker(s): ${devs[0].name}` : "No Cast speakers found on LAN");
        }
      }
      list.appendChild(metaNote);
    } catch (e) {
      list.innerHTML = '<div class="empty">Unable to load Cast devices.</div>';
    }
  }

  async function setCastSpeakerVol(uuid, level) {
    try {
      await fetch("/api/cast/volume", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ target: uuid, level: Math.max(0, Math.min(1, level)) })
      });
    } catch (e) {
      showToast("Volume update failed");
    }
  }

  async function toggleRemoteOutput(target, enabled, label) {
    showToast(enabled ? `Enabling ${label || (target === "web" ? "Web Dock" : "Cast")}...` : `Disabling ${label || (target === "web" ? "Web Dock" : "Cast")}...`);
    try {
      const res = await fetch("/api/cast/toggle", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ target, enabled })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showToast(data.detail || "Failed to toggle output");
        return;
      }
      if (data.state) renderState(data.state);
      refreshRemoteCastList();
      showToast(`Output: ${data.output_summary || "Updated"}`);
    } catch (e) {
      showToast("Connection error");
    }
  }

  function openRemoteCastModal() {
    document.getElementById("castModalBackdrop").classList.add("open");
    refreshRemoteCastList();
  }

  function closeRemoteCastModal() {
    clearTimeout(remoteCastScanTimer);
    remoteWaitingScanFinish = false;
    document.getElementById("castModalBackdrop").classList.remove("open");
  }

  async function scanRemoteCast() {
    const scanBtn = document.getElementById("btnRemoteCastScan");
    if (scanBtn) {
      scanBtn.disabled = true;
      scanBtn.textContent = "Scanning...";
    }
    remoteWaitingScanFinish = true;
    try {
      await fetch("/api/cast/scan", { method: "POST" });
      showToast("Scanning LAN for Cast speakers...");
      refreshRemoteCastList();
    } catch (e) {
      remoteWaitingScanFinish = false;
      showToast("Cast scan failed");
    }
  }

  async function selectRemoteOutput(target) {
    showToast(target === "web" ? "Switching to Web Dock..." : "Connecting to Cast speaker...");
    try {
      const res = await fetch("/api/cast/select", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ target })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showToast(data.detail || "Failed to switch output");
        return;
      }
      if (data.state) renderState(data.state);
      closeRemoteCastModal();
      showToast(target === "web" ? "Output: Web Player (Dock)" : `Output: ${data.active_name || "Google Cast"}`);
    } catch (e) {
      showToast("Connection error");
    }
  }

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
      if (payload.action === "cycle_normalize") {
        const nm = state.normalize_mode || "off";
        if (nm === "off") showToast("Volume Normalize: OFF (100% Bit-Perfect)");
        else if (nm === "yt_only") showToast("Volume Normalize: YT ONLY (-14 LUFS · Local Bit-Perfect)");
        else showToast("Volume Normalize: ALL TRACKS (-14 LUFS)");
      }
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
    const btnRemoteOutput = document.getElementById("btnRemoteOutput");
    const castVolRow = document.getElementById("castVolRow");
    const castVolSlider = document.getElementById("castVolSlider");
    const castVolText = document.getElementById("castVolText");
    const serverPill = document.getElementById("serverHealthPill");
    const npLabel = document.getElementById("npLabel");
    const activeCastList = Array.isArray(state.active_cast_devices) ? state.active_cast_devices : [];
    const isCastMode = activeCastList.length > 0;
    const isWebOn = state.web_enabled !== false;

    if (btnRemoteOutput) {
      btnRemoteOutput.classList.toggle("cast-on", isCastMode);
      const summary = state.output_summary || (isCastMode ? (state.cast_name || "Cast") : "Dock");
      btnRemoteOutput.innerHTML = isCastMode
        ? `&#128225; ${escapeHtml(summary.slice(0, 15))} &#9662;`
        : `&#128266; ${escapeHtml(summary.slice(0, 14))} &#9662;`;
    }
    if (castVolRow) {
      castVolRow.style.display = isCastMode ? "flex" : "none";
      const lbl = castVolRow.querySelector(".cast-vol-label");
      if (lbl) lbl.innerHTML = activeCastList.length > 1 ? `&#128266; All Cast (${activeCastList.length})` : "&#128266; Cast Vol";
      if (isCastMode && castVolSlider && !isCastVolDragging && Date.now() >= castVolLockUntil && typeof state.cast_volume === "number") {
        const pct = Math.round(state.cast_volume * 100);
        castVolSlider.value = String(pct);
        if (castVolText) castVolText.textContent = `${pct}%`;
      }
    }

    if (dockLinkPill) {
      dockLinkPill.classList.remove("online", "unarmed");
      if (isCastMode && !isWebOn) {
        dockLinkPill.classList.add("online");
        dockLinkPill.innerHTML = `&#9679; Cast (${activeCastList.length})`;
      } else if (state.player_online && state.player_armed) {
        dockLinkPill.classList.add("online");
        dockLinkPill.innerHTML = isCastMode ? `&#9679; Dock + ${activeCastList.length}` : "&#9679; iPhone 4s";
      } else if (state.player_online) {
        dockLinkPill.classList.add("unarmed");
        dockLinkPill.innerHTML = "&#9888; Tap Arm";
      } else if (isCastMode) {
        dockLinkPill.classList.add("online");
        dockLinkPill.innerHTML = `&#9679; Cast (${activeCastList.length})`;
      } else {
        dockLinkPill.innerHTML = "&#9888; Dock Offline";
      }
    }
    if (dockWarnBanner) {
      dockWarnBanner.classList.remove("offline");
      if (!isWebOn) {
        dockWarnBanner.style.display = "none";
      } else if (!state.player_online && state.current_track && (state.status === "playing" || state.status === "buffering")) {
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
    const btnNormalize = document.getElementById("btnNormalize");
    const btnSaveTrack = document.getElementById("btnSaveTrack");

    if (btnNormalize) {
      const nm = state.normalize_mode || "off";
      btnNormalize.classList.remove("yt", "all");
      if (nm === "yt_only") {
        btnNormalize.classList.add("yt");
        btnNormalize.innerHTML = "&#128266; Norm: YT";
      } else if (nm === "all") {
        btnNormalize.classList.add("all");
        btnNormalize.innerHTML = "&#128266; Norm: ALL";
      } else {
        btnNormalize.innerHTML = "&#128266; Norm: OFF";
      }
    }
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


@app.get("/api/display/vu")
async def get_display_vu() -> JSONResponse:
    return JSONResponse(content=dock_state.get_display_vu(), headers=NO_CACHE_HEADERS)


@app.get("/api/display/cover")
async def get_display_cover() -> Response:
    img_bytes, mime = await asyncio.to_thread(dock_state.get_current_cover_bytes)
    if not img_bytes or not mime:
        raise HTTPException(status_code=404, detail="No local cover artwork available.")
    return Response(content=img_bytes, media_type=mime, headers=NO_CACHE_HEADERS)


def _search_local_library_best_match(query: str) -> Optional[Dict[str, Any]]:
    """Find best matching local lossless/opus track for Quick Add (prefers lossless formats)."""
    norm_q = _normalize_match_text(query)
    if not norm_q:
        return None
    q_tokens = [w for w in norm_q.split() if len(w) >= 2]
    tracks = scan_local_library()
    if not tracks:
        return None

    scored: List[tuple[int, int, Dict[str, Any]]] = []
    for t in tracks:
        ext = "." + str(t.get("format", "")).lower()
        fmt_prio = LOCAL_FORMAT_PRIORITY.get(ext, 99)
        norm_title = _normalize_match_text(t.get("title", ""))
        norm_combo = _normalize_match_text(f"{t.get('title', '')} {t.get('artist', '')}")
        if norm_q == norm_title:
            scored.append((0, fmt_prio, t))
        elif norm_q in norm_title:
            scored.append((1, fmt_prio, t))
        elif q_tokens and all(tok in norm_title for tok in q_tokens):
            scored.append((2, fmt_prio, t))
        elif q_tokens and all(tok in norm_combo for tok in q_tokens):
            scored.append((3, fmt_prio, t))

    if not scored:
        return None
    scored.sort(key=lambda item: (item[0], item[1], len(item[2].get("title", ""))))
    return scored[0][2]


@app.post("/api/display/quick_add")
async def display_quick_add(req: QuickAddRequest) -> JSONResponse:
    """Quick Add: search Local Lossless first, fallback to YouTube #1 result, then play now or insert at queue[0]."""
    dock_state.record_remote_heartbeat()
    query = req.query.strip()
    if not query:
        raise HTTPException(status_code=400, detail="Please enter a song name or YouTube URL.")

    is_url = query.startswith("http://") or query.startswith("https://")
    payload: Optional[TrackPayload] = None
    matched_source = "youtube"

    # 1. Local Lossless Library lookup first (0 YouTube requests!)
    if not is_url:
        local_match = await asyncio.to_thread(_search_local_library_best_match, query)
        if local_match is not None:
            matched_source = "local"
            payload = TrackPayload(
                title=local_match["title"],
                artist=local_match["artist"],
                source="local",
                target=local_match["target"],
                duration=local_match["duration"],
            )

    # 2. Fallback to YouTube #1 result (fast Innertube search first, then yt-dlp fallback)
    if payload is None:
        yt_item: Optional[Dict[str, Any]] = None
        if not is_url:
            innertube_hits = await asyncio.to_thread(
                vibe_interrogator._innertube_search,
                query,
                "Quick Add",
                "",
                "YouTube",
                False,
            )
            if innertube_hits:
                first = innertube_hits[0]
                yt_item = {
                    "title": first["title"],
                    "artist": first.get("author") or "YouTube",
                    "duration": first.get("duration") or "",
                    "target": first["target"],
                }

        if yt_item is None:
            try:
                yt_results = await asyncio.to_thread(_run_yt_dlp_search, query)
                if yt_results:
                    yt_item = yt_results[0]
            except (subprocess.TimeoutExpired, RuntimeError) as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc

        if yt_item is None:
            raise HTTPException(status_code=404, detail=f"ไม่พบเพลงสำหรับ '{query}'")

        matched_source = "youtube"
        payload = TrackPayload(
            title=yt_item["title"],
            artist=yt_item.get("artist") or "YouTube",
            source="youtube",
            target=yt_item["target"],
            duration=yt_item.get("duration") or "",
        )

    state, action_taken, track = dock_state.add_queue_front(payload)
    if track.get("cache_hit"):
        matched_source = "local"
    logger.info(
        "[display] Quick Add (%s -> %s): %s",
        matched_source.upper(),
        action_taken,
        track["title"],
    )
    return JSONResponse(
        content={
            "matched_source": matched_source,
            "action_taken": action_taken,
            "track": track,
            "state": state,
        },
        headers=NO_CACHE_HEADERS,
    )


@app.get("/api/display/suggested")
async def get_display_suggested() -> JSONResponse:
    """Return up to 4 suggested next tracks (YouTube Innertube /next RAM-cached, or Local Library sample)."""
    state = dock_state.get_state()
    track = state.get("current_track")
    if not track:
        return JSONResponse(
            content={"mode": "standby", "track_version_id": state["track_version_id"], "cached": True, "items": []},
            headers=NO_CACHE_HEADERS,
        )

    queue = state.get("queue") or []
    queued_targets = {str(q.get("target", "")).strip() for q in queue}
    queued_vids = {extract_youtube_video_id(t) for t in queued_targets}
    queued_vids.discard("")

    if track.get("source") == "youtube":
        cur_vid = state.get("youtube_video_id") or extract_youtube_video_id(track.get("target", ""))
        if not cur_vid:
            return JSONResponse(
                content={"mode": "youtube", "track_version_id": state["track_version_id"], "cached": False, "items": []},
                headers=NO_CACHE_HEADERS,
            )
        raw_items, from_cache = await asyncio.to_thread(fetch_youtube_related_tracks, cur_vid)
        filtered = [
            it for it in raw_items
            if it["video_id"] != cur_vid and it["video_id"] not in queued_vids and it["target"] not in queued_targets
        ][:4]
        return JSONResponse(
            content={
                "mode": "youtube",
                "video_id": cur_vid,
                "track_version_id": state["track_version_id"],
                "cached": from_cache,
                "items": filtered,
            },
            headers=NO_CACHE_HEADERS,
        )

    # Local track: offer up to 4 unqueued local library tracks (cached in RAM per track_version_id)
    local_tracks = scan_local_library()
    cur_target = str(track.get("target", "")).strip()
    eligible = [
        t for t in local_tracks
        if t.get("target") != cur_target and t.get("target") not in queued_targets
    ]
    rng = random.Random(f"local_sug_{state['track_version_id']}_{cur_target}")
    picked = rng.sample(eligible, min(4, len(eligible))) if eligible else []
    local_items = [
        {
            "video_id": "",
            "title": t["title"],
            "artist": t["artist"],
            "duration": t["duration"],
            "source": "local",
            "target": t["target"],
            "thumbnail": "",
        }
        for t in picked
    ]
    return JSONResponse(
        content={
            "mode": "local",
            "track_version_id": state["track_version_id"],
            "cached": True,
            "items": local_items,
        },
        headers=NO_CACHE_HEADERS,
    )


# ---------------------------------------------------------------------------
# Frontend 3: /display — Vintage Analog Hi-Fi Deck Display (Zero Audio Stream)
# ---------------------------------------------------------------------------
DISPLAY_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
<meta name="theme-color" content="#0d0e11">
<title>LUMEI SOUND DECK — Analog Hi-Fi Display</title>
<style>
  :root {
    --chassis-top: #1a1c21;
    --chassis-mid: #121418;
    --chassis-bot: #0b0c0f;
    --panel-bg: #14161b;
    --gold: #d6b36e;
    --gold-dim: rgba(214, 179, 110, 0.34);
    --gold-faint: rgba(214, 179, 110, 0.14);
    --amber-hi: #ffd080;
    --amber-mid: #ffb347;
    --amber-lo: #ff8c24;
    --amber-glow: rgba(255, 160, 56, 0.38);
    --peak-red: #ff2b2b;
    --green-led: #4ade80;
    --text: #f3efe6;
    --muted: #989388;
  }
  * { box-sizing: border-box; }
  html, body {
    margin: 0;
    padding: 0;
    width: 100%;
    height: 100%;
    background: radial-gradient(circle at 50% 0%, #20232b 0%, #0d0e11 72%);
    color: var(--text);
    font-family: "Segoe UI", -apple-system, BlinkMacSystemFont, Roboto, Inter, sans-serif;
    overflow: hidden;
    user-select: none;
    -webkit-font-smoothing: antialiased;
  }
  .deck-shell {
    position: relative;
    width: 100%;
    height: 100%;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    padding: clamp(12px, 2.2vh, 26px) clamp(14px, 2.8vw, 36px);
    background:
      repeating-linear-gradient(
        180deg,
        rgba(255, 255, 255, 0.014) 0px,
        rgba(255, 255, 255, 0.014) 1px,
        transparent 1px,
        transparent 3px
      ),
      linear-gradient(180deg, var(--chassis-top) 0%, var(--chassis-mid) 52%, var(--chassis-bot) 100%);
  }
  .deck-frame {
    position: relative;
    flex: 1;
    min-height: 0;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    border: 1px solid var(--gold-dim);
    border-radius: 16px;
    padding: clamp(14px, 2.2vh, 24px) clamp(16px, 2.5vw, 30px);
    background: linear-gradient(180deg, rgba(28, 30, 36, 0.86) 0%, rgba(14, 15, 19, 0.94) 100%);
    box-shadow:
      inset 0 1px 0 rgba(255, 232, 185, 0.16),
      inset 0 -1px 0 rgba(0, 0, 0, 0.8),
      0 24px 60px rgba(0, 0, 0, 0.65);
  }
  /* Top Champagne Trim Header */
  .deck-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding-bottom: 12px;
    border-bottom: 1px solid var(--gold-faint);
    flex-wrap: wrap;
  }
  .brand-plate {
    display: flex;
    align-items: center;
    gap: 12px;
    min-width: 0;
  }
  .power-led {
    width: 10px;
    height: 10px;
    border-radius: 50%;
    background: var(--amber-mid);
    box-shadow: 0 0 10px var(--amber-lo), 0 0 4px #fff inset;
    flex-shrink: 0;
  }
  .brand-name {
    font-size: clamp(13px, 1.5vw, 17px);
    font-weight: 700;
    letter-spacing: 0.22em;
    color: var(--gold);
    text-transform: uppercase;
    white-space: nowrap;
  }
  .brand-model {
    font-size: 11px;
    letter-spacing: 0.16em;
    color: var(--muted);
    text-transform: uppercase;
    border-left: 1px solid var(--gold-dim);
    padding-left: 10px;
    white-space: nowrap;
  }
  .hw-pills {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .hw-pill {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.11em;
    text-transform: uppercase;
    padding: 5px 11px;
    border-radius: 6px;
    background: rgba(0, 0, 0, 0.48);
    border: 1px solid rgba(255, 255, 255, 0.12);
    color: var(--muted);
    white-space: nowrap;
  }
  .hw-pill.pcm {
    color: var(--amber-hi);
    border-color: rgba(255, 179, 71, 0.45);
    box-shadow: inset 0 0 12px rgba(255, 140, 36, 0.15);
  }
  .hw-pill.hls {
    color: #fcd34d;
    border-color: rgba(245, 158, 11, 0.5);
    box-shadow: inset 0 0 12px rgba(245, 158, 11, 0.14);
  }
  .hw-pill.armed {
    color: var(--green-led);
    border-color: rgba(74, 222, 128, 0.42);
  }
  .hw-pill.warn {
    color: #fcd34d;
    border-color: rgba(245, 158, 11, 0.45);
  }
  .hw-pill.offline {
    color: #f87171;
    border-color: rgba(248, 113, 113, 0.45);
  }
  .hw-pill.repeat {
    color: var(--gold);
    border-color: var(--gold-dim);
    display: none;
  }
  .hw-pill.norm {
    color: #86efac;
    border-color: rgba(74, 222, 128, 0.42);
    display: none;
  }
  .hw-pill.bitperfect {
    color: var(--gold);
    border-color: var(--gold-dim);
    display: none;
  }
  .hw-btn {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.11em;
    text-transform: uppercase;
    padding: 5px 11px;
    border-radius: 6px;
    background: rgba(214, 179, 110, 0.12);
    border: 1px solid var(--gold-dim);
    color: var(--gold);
    cursor: pointer;
    white-space: nowrap;
    transition: background 0.15s ease, border-color 0.15s ease, transform 0.1s ease;
  }
  .hw-btn:hover {
    background: rgba(214, 179, 110, 0.22);
    border-color: var(--gold);
  }
  .hw-btn:active {
    transform: scale(0.97);
  }
  .hw-btn.cast-active {
    color: #7dd3fc;
    border-color: rgba(56, 189, 248, 0.55);
    background: rgba(56, 189, 248, 0.14);
  }
  .disp-cast-popover {
    position: absolute;
    top: 56px;
    right: 24px;
    z-index: 70;
    width: 310px;
    background: rgba(16, 18, 23, 0.98);
    border: 1px solid var(--gold-dim);
    border-radius: 12px;
    padding: 12px;
    box-shadow: 0 20px 50px rgba(0, 0, 0, 0.78);
    display: none;
  }
  .disp-cast-popover.open {
    display: block;
  }
  .disp-cast-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 10px;
    font-size: 11px;
    font-weight: 800;
    letter-spacing: 0.14em;
    color: var(--gold);
    text-transform: uppercase;
  }
  .disp-cast-list {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .disp-cast-item {
    width: 100%;
    text-align: left;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 8px 10px;
    border-radius: 8px;
    background: rgba(255, 255, 255, 0.04);
    border: 1px solid rgba(255, 255, 255, 0.1);
    color: var(--text);
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
  }
  .disp-cast-item:hover {
    border-color: var(--gold-dim);
    background: rgba(214, 179, 110, 0.12);
  }
  .disp-cast-item.active {
    border-color: rgba(56, 189, 248, 0.6);
    background: rgba(56, 189, 248, 0.14);
    color: #e0f2fe;
  }
  .disp-cast-check {
    width: 16px;
    height: 16px;
    border-radius: 4px;
    border: 1.5px solid rgba(255, 255, 255, 0.25);
    background: rgba(0, 0, 0, 0.45);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: 11px;
    font-weight: 800;
    color: transparent;
    flex-shrink: 0;
  }
  .disp-cast-item.active .disp-cast-check {
    border-color: #38bdf8;
    background: #0284c7;
    color: #ffffff;
  }
  .disp-cast-vol-inline {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 5px 10px 7px;
    margin-top: -4px;
    border-radius: 0 0 8px 8px;
    background: rgba(56, 189, 248, 0.08);
    border: 1px solid rgba(56, 189, 248, 0.35);
    border-top: none;
    font-size: 10px;
    color: #7dd3fc;
  }
  .disp-cast-vol-inline input[type="range"] {
    flex: 1;
    accent-color: #38bdf8;
  }
  .disp-cast-sub {
    font-size: 10px;
    color: var(--muted);
    font-weight: 500;
    margin-top: 2px;
  }
  .disp-cast-vol-box {
    margin-top: 10px;
    padding-top: 9px;
    border-top: 1px solid var(--gold-faint);
    display: none;
    align-items: center;
    gap: 8px;
    font-size: 11px;
    color: #7dd3fc;
  }
  .disp-cast-vol-box input[type="range"] {
    flex: 1;
    accent-color: #38bdf8;
    cursor: pointer;
  }
  .viz-panel {
    display: none;
  }
  .viz-panel.active {
    display: block;
  }
  .canvas-unit {
    background: linear-gradient(180deg, #1b1d22 0%, #0d0e12 100%);
    border: 1px solid var(--gold-dim);
    border-radius: 12px;
    padding: clamp(10px, 1.4vw, 16px);
    box-shadow:
      inset 0 2px 10px rgba(0, 0, 0, 0.85),
      0 12px 30px rgba(0, 0, 0, 0.55);
  }
  .vfd-window {
    position: relative;
    width: 100%;
    height: clamp(185px, 28vh, 285px);
    border-radius: 8px;
    overflow: hidden;
    border: 2px solid #26241f;
    background: radial-gradient(ellipse at 50% 55%, #0b1615 0%, #050809 75%, #020304 100%);
    box-shadow:
      inset 0 0 26px rgba(0, 0, 0, 0.92),
      0 0 22px rgba(46, 232, 165, 0.08);
  }
  .notes-window {
    position: relative;
    width: 100%;
    height: clamp(185px, 28vh, 285px);
    border-radius: 8px;
    overflow: hidden;
    border: 2px solid #2b241a;
    background: radial-gradient(ellipse at 50% 85%, #23180c 0%, #100d0a 58%, #070709 100%);
    box-shadow:
      inset 0 0 28px rgba(0, 0, 0, 0.9),
      0 0 24px rgba(255, 168, 56, 0.1);
  }
  .viz-canvas {
    width: 100%;
    height: 100%;
    display: block;
  }
  .vfd-scale-row {
    display: flex;
    justify-content: space-between;
    padding: 8px 6px 0;
    font-family: "Consolas", "SFMono-Regular", ui-monospace, monospace;
    font-size: 10px;
    letter-spacing: 0.08em;
    color: var(--muted);
  }

  /* Main Side-by-Side Stage */
  .deck-stage {
    flex: 1;
    min-height: 0;
    display: grid;
    grid-template-columns: minmax(260px, 0.92fr) minmax(360px, 1.38fr);
    gap: clamp(18px, 3vw, 38px);
    align-items: center;
    padding: clamp(12px, 2vh, 22px) 0;
  }

  /* Left Column: Cover Art + Track Info */
  .art-column {
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: clamp(12px, 1.8vh, 20px);
    min-width: 0;
    height: 100%;
  }
  .art-bezel {
    position: relative;
    width: min(30vh, 26vw, 290px);
    aspect-ratio: 1 / 1;
    border-radius: 12px;
    padding: 6px;
    background: linear-gradient(145deg, #2d2a24 0%, #141417 60%, #26221b 100%);
    border: 1px solid var(--gold-dim);
    box-shadow:
      0 18px 40px rgba(0, 0, 0, 0.65),
      inset 0 1px 0 rgba(255, 225, 165, 0.25);
    overflow: hidden;
  }
  .art-inner {
    position: relative;
    width: 100%;
    height: 100%;
    border-radius: 7px;
    overflow: hidden;
    background: radial-gradient(circle at 50% 45%, #23201b 0%, #0d0d10 85%);
    display: flex;
    align-items: center;
    justify-content: center;
  }
  #coverImg {
    width: 100%;
    height: 100%;
    object-fit: cover;
    display: none;
  }
  .vinyl-fallback {
    width: 86%;
    height: 86%;
    display: flex;
    align-items: center;
    justify-content: center;
  }
  .vinyl-svg {
    width: 100%;
    height: 100%;
    filter: drop-shadow(0 8px 18px rgba(0, 0, 0, 0.7));
    animation: vinylSpin 9s linear infinite;
    animation-play-state: paused;
  }
  .vinyl-svg.spinning {
    animation-play-state: running;
  }
  @keyframes vinylSpin {
    from { transform: rotate(0deg); }
    to { transform: rotate(360deg); }
  }
  .art-sheen {
    position: absolute;
    inset: 0;
    pointer-events: none;
    background: linear-gradient(135deg, rgba(255, 255, 255, 0.1) 0%, rgba(255, 255, 255, 0.0) 42%);
  }

  .meta-block {
    width: 100%;
    max-width: 440px;
    text-align: center;
    min-width: 0;
  }
  .state-caption {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.22em;
    color: var(--amber-mid);
    text-transform: uppercase;
    margin-bottom: 6px;
  }
  .track-title {
    font-size: clamp(18px, 2.2vw, 27px);
    font-weight: 700;
    color: var(--text);
    line-height: 1.25;
    margin: 0 0 6px;
    display: -webkit-box;
    -webkit-line-clamp: 2;
    -webkit-box-orient: vertical;
    overflow: hidden;
  }
  .track-artist {
    font-size: clamp(13px, 1.3vw, 16px);
    color: var(--muted);
    margin: 0 0 14px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .retry-track-btn {
    display: none;
    margin: 0 auto 10px;
    padding: 7px 16px;
    border-radius: 8px;
    background: rgba(239, 68, 68, 0.16);
    border: 1px solid rgba(248, 113, 113, 0.58);
    color: #fca5a5;
    font-size: 12px;
    font-weight: 800;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    cursor: pointer;
    box-shadow: 0 0 16px rgba(239, 68, 68, 0.18);
    transition: background 0.15s ease, transform 0.1s ease;
  }
  .retry-track-btn:hover {
    background: rgba(239, 68, 68, 0.28);
    color: #ffffff;
  }
  .retry-track-btn:active {
    transform: scale(0.97);
  }
  .up-next-retry-btn {
    display: none;
    padding: 2px 9px;
    border-radius: 4px;
    background: rgba(239, 68, 68, 0.18);
    border: 1px solid rgba(248, 113, 113, 0.55);
    color: #fca5a5;
    font-size: 10px;
    font-weight: 800;
    letter-spacing: 0.08em;
    cursor: pointer;
    flex-shrink: 0;
  }
  .up-next-retry-btn:hover {
    background: rgba(239, 68, 68, 0.32);
    color: #ffffff;
  }
  .up-next-badge.failed {
    display: inline-block;
    color: #fca5a5;
    background: rgba(239, 68, 68, 0.16);
    border: 1px solid rgba(248, 113, 113, 0.48);
  }
  .up-next-badge.retrying {
    display: inline-block;
    color: #fcd34d;
    background: rgba(245, 158, 11, 0.16);
    border: 1px solid rgba(245, 158, 11, 0.45);
  }

  .progress-wrap {
    width: 100%;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .time-readout {
    font-family: "Consolas", "SFMono-Regular", ui-monospace, monospace;
    font-size: 12px;
    color: var(--gold);
    min-width: 38px;
    flex-shrink: 0;
  }
  .seek-track-box {
    position: relative;
    flex: 1;
    height: 18px;
    display: flex;
    align-items: center;
    min-width: 80px;
  }
  .progress-track {
    position: absolute;
    left: 0;
    right: 0;
    height: 6px;
    border-radius: 999px;
    background: rgba(0, 0, 0, 0.65);
    border: 1px solid rgba(214, 179, 110, 0.22);
    overflow: hidden;
    pointer-events: none;
  }
  .progress-fill {
    height: 100%;
    width: 0%;
    border-radius: 999px;
    background: linear-gradient(90deg, var(--amber-lo), var(--amber-hi));
    box-shadow: 0 0 10px var(--amber-glow);
  }
  .display-seek-slider {
    position: relative;
    z-index: 2;
    width: 100%;
    height: 18px;
    margin: 0;
    background: transparent;
    -webkit-appearance: none;
    appearance: none;
    outline: none;
    cursor: pointer;
  }
  .display-seek-slider::-webkit-slider-runnable-track {
    height: 6px;
    background: transparent;
  }
  .display-seek-slider::-webkit-slider-thumb {
    -webkit-appearance: none;
    appearance: none;
    width: 13px;
    height: 13px;
    border-radius: 50%;
    background: var(--amber-hi);
    border: 1.5px solid #2b1806;
    box-shadow: 0 0 8px rgba(255, 179, 71, 0.8);
    margin-top: -3.5px;
    transition: transform 0.12s ease;
  }
  .display-seek-slider:hover:not(:disabled)::-webkit-slider-thumb {
    transform: scale(1.22);
  }
  .display-seek-slider:disabled {
    cursor: default;
  }
  .display-seek-slider:disabled::-webkit-slider-thumb {
    opacity: 0;
  }
  .disp-ctrl-group {
    display: flex;
    align-items: center;
    gap: 5px;
    flex-shrink: 0;
    margin-left: 2px;
  }
  .disp-icon-btn {
    width: 30px;
    height: 28px;
    border-radius: 7px;
    background: rgba(214, 179, 110, 0.12);
    border: 1px solid var(--gold-dim);
    color: var(--gold);
    display: flex;
    align-items: center;
    justify-content: center;
    cursor: pointer;
    padding: 0;
    transition: background 0.15s ease, border-color 0.15s ease, transform 0.1s ease;
  }
  .disp-icon-btn:hover {
    background: rgba(214, 179, 110, 0.24);
    border-color: var(--gold);
    color: var(--amber-hi);
  }
  .disp-icon-btn:active {
    transform: scale(0.94);
  }
  .disp-icon-btn.active {
    background: rgba(255, 179, 71, 0.28);
    border-color: var(--amber-hi);
    color: var(--amber-hi);
    box-shadow: 0 0 12px rgba(255, 160, 56, 0.35);
  }
  .disp-icon-btn.saved {
    background: rgba(34, 197, 94, 0.22);
    border-color: rgba(74, 222, 128, 0.65);
    color: var(--green-led);
  }
  .disp-icon-btn:disabled {
    opacity: 0.32;
    cursor: default;
  }
  .disp-icon-btn svg {
    width: 13px;
    height: 13px;
    fill: currentColor;
    display: block;
  }

  /* Right Column: Quick Add Bar + 3-Mode Visualizer */
  .vu-column {
    display: flex;
    flex-direction: column;
    justify-content: center;
    gap: clamp(9px, 1.3vh, 14px);
    min-width: 0;
  }
  .quick-add-form {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px 8px;
    border-radius: 10px;
    background: rgba(10, 11, 14, 0.72);
    border: 1px solid var(--gold-dim);
    box-shadow: inset 0 1px 6px rgba(0, 0, 0, 0.75);
  }
  .quick-add-form:focus-within {
    border-color: var(--gold);
    box-shadow: inset 0 1px 6px rgba(0, 0, 0, 0.75), 0 0 14px rgba(214, 179, 110, 0.18);
  }
  .quick-add-input {
    flex: 1;
    min-width: 0;
    background: transparent;
    border: none;
    outline: none;
    color: var(--text);
    font-size: 13px;
    padding: 5px 6px;
    font-family: inherit;
    user-select: text;
  }
  .quick-add-input::placeholder {
    color: var(--muted);
    opacity: 0.8;
  }
  .quick-add-btn {
    background: linear-gradient(135deg, rgba(255, 179, 71, 0.24), rgba(214, 179, 110, 0.16));
    border: 1px solid var(--gold-dim);
    color: var(--amber-hi);
    font-size: 11px;
    font-weight: 800;
    letter-spacing: 0.08em;
    padding: 6px 12px;
    border-radius: 7px;
    cursor: pointer;
    white-space: nowrap;
    flex-shrink: 0;
    transition: background 0.15s ease, border-color 0.15s ease, transform 0.1s ease;
  }
  .quick-add-btn:hover:not(:disabled) {
    background: linear-gradient(135deg, rgba(255, 179, 71, 0.36), rgba(214, 179, 110, 0.28));
    border-color: var(--gold);
  }
  .quick-add-btn:active:not(:disabled) {
    transform: scale(0.96);
  }
  .quick-add-btn:disabled {
    opacity: 0.5;
    cursor: wait;
  }
  .vu-bay {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: clamp(12px, 1.8vw, 22px);
  }
  .vu-unit {
    background: linear-gradient(180deg, #1b1d22 0%, #0d0e12 100%);
    border: 1px solid var(--gold-dim);
    border-radius: 12px;
    padding: clamp(10px, 1.4vw, 16px);
    box-shadow:
      inset 0 2px 10px rgba(0, 0, 0, 0.85),
      0 12px 30px rgba(0, 0, 0, 0.55);
  }
  .vu-window {
    position: relative;
    width: 100%;
    aspect-ratio: 1.58 / 1;
    border-radius: 8px;
    overflow: hidden;
    border: 2px solid #2a241b;
    background:
      radial-gradient(ellipse at 50% 18%, #ffe19c 0%, #ffb347 46%, #e37c1c 88%, #8f430b 100%);
    box-shadow:
      inset 0 0 24px rgba(84, 34, 4, 0.55),
      inset 0 2px 10px rgba(255, 244, 210, 0.45),
      0 0 26px rgba(255, 148, 40, 0.2);
  }
  .vu-window::after {
    content: "";
    position: absolute;
    inset: 0;
    pointer-events: none;
    background: linear-gradient(180deg, rgba(255, 255, 255, 0.22) 0%, rgba(255, 255, 255, 0) 36%, rgba(0, 0, 0, 0.16) 100%);
  }
  .vu-svg {
    width: 100%;
    height: 100%;
    display: block;
  }
  .peak-led-wrap {
    position: absolute;
    top: 8px;
    right: 10px;
    z-index: 3;
    display: flex;
    align-items: center;
    gap: 5px;
    background: rgba(24, 14, 6, 0.72);
    padding: 2px 6px;
    border-radius: 4px;
    border: 1px solid rgba(255, 200, 130, 0.25);
  }
  .peak-label {
    font-size: 9px;
    font-weight: 800;
    letter-spacing: 0.12em;
    color: #f6d7a7;
  }
  .peak-led {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: #3d1212;
    border: 1px solid #1b0707;
    transition: background 0.05s ease, box-shadow 0.05s ease;
  }
  .peak-led.hot {
    background: var(--peak-red);
    box-shadow: 0 0 10px var(--peak-red), 0 0 18px rgba(255, 43, 43, 0.85);
  }
  .vu-caption-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-top: 9px;
    padding: 0 2px;
  }
  .vu-ch {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.18em;
    color: var(--gold);
  }
  .vu-db {
    font-family: "Consolas", "SFMono-Regular", ui-monospace, monospace;
    font-size: 11px;
    color: var(--muted);
  }
  .vu-source-strip {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 8px 14px;
    border-radius: 8px;
    background: rgba(0, 0, 0, 0.42);
    border: 1px solid var(--gold-faint);
    font-size: 11px;
    letter-spacing: 0.12em;
    color: var(--muted);
    text-transform: uppercase;
  }
  .vu-source-strip strong {
    color: var(--amber-mid);
    font-weight: 700;
  }

  /* Compact Suggested Next Strip (Above Footer — Zero Scrollbar) */
  .suggested-strip {
    display: none;
    flex-direction: column;
    gap: 6px;
    padding: 8px 0 9px;
    border-top: 1px solid var(--gold-faint);
    flex-shrink: 0;
  }
  .suggested-strip.visible {
    display: flex;
  }
  .suggested-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 10px;
    font-weight: 800;
    letter-spacing: 0.16em;
    color: var(--gold);
    text-transform: uppercase;
  }
  .suggested-sub {
    color: var(--muted);
    font-weight: 600;
    letter-spacing: 0.08em;
  }
  .suggested-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 9px;
  }
  .sug-card {
    display: flex;
    align-items: center;
    gap: 9px;
    padding: 7px 9px;
    border-radius: 9px;
    background: rgba(14, 15, 19, 0.85);
    border: 1px solid rgba(214, 179, 110, 0.22);
    cursor: pointer;
    text-align: left;
    color: var(--text);
    transition: border-color 0.15s ease, background 0.15s ease, transform 0.1s ease;
    min-width: 0;
    width: 100%;
  }
  .sug-card:hover:not(:disabled) {
    background: rgba(214, 179, 110, 0.1);
    border-color: var(--gold);
  }
  .sug-card:active:not(:disabled) {
    transform: scale(0.985);
  }
  .sug-card.queued {
    border-color: rgba(74, 222, 128, 0.5);
    background: rgba(34, 197, 94, 0.1);
    cursor: default;
  }
  .sug-thumb {
    width: 42px;
    height: 42px;
    border-radius: 6px;
    object-fit: cover;
    background: #1d1a15;
    border: 1px solid rgba(214, 179, 110, 0.28);
    flex-shrink: 0;
  }
  .sug-thumb-local {
    width: 42px;
    height: 42px;
    border-radius: 6px;
    background: radial-gradient(circle at 45% 40%, #3a2a14 0%, #15120e 85%);
    border: 1px solid rgba(214, 179, 110, 0.32);
    color: var(--amber-mid);
    font-size: 18px;
    display: flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
  .sug-meta {
    min-width: 0;
    flex: 1;
  }
  .sug-title {
    font-size: 11.5px;
    font-weight: 700;
    line-height: 1.25;
    color: var(--text);
    display: -webkit-box;
    -webkit-line-clamp: 2;
    -webkit-box-orient: vertical;
    overflow: hidden;
    margin-bottom: 2px;
  }
  .sug-info {
    font-size: 10px;
    color: var(--muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .sug-act {
    font-size: 13px;
    font-weight: 800;
    color: var(--gold);
    background: rgba(214, 179, 110, 0.12);
    border: 1px solid var(--gold-dim);
    border-radius: 6px;
    padding: 4px 8px;
    flex-shrink: 0;
    letter-spacing: 0.04em;
  }
  .sug-card.queued .sug-act {
    font-size: 9.5px;
    color: var(--green-led);
    background: rgba(34, 197, 94, 0.18);
    border-color: rgba(74, 222, 128, 0.55);
    padding: 4px 6px;
  }

  /* Bottom Up Next Footer */
  .deck-footer {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 14px;
    padding-top: 11px;
    border-top: 1px solid var(--gold-faint);
    font-size: 12px;
    min-width: 0;
  }
  .up-next-box {
    display: flex;
    align-items: center;
    gap: 10px;
    min-width: 0;
    flex: 1;
  }
  .up-next-tag {
    font-size: 10px;
    font-weight: 800;
    letter-spacing: 0.16em;
    color: var(--gold);
    border: 1px solid var(--gold-dim);
    padding: 3px 8px;
    border-radius: 4px;
    flex-shrink: 0;
  }
  .up-next-text {
    color: var(--text);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    opacity: 0.9;
  }
  .up-next-badge {
    font-size: 10px;
    font-weight: 700;
    padding: 2px 7px;
    border-radius: 4px;
    flex-shrink: 0;
    display: none;
  }
  .up-next-badge.ready {
    display: inline-block;
    color: #86efac;
    background: rgba(34, 197, 94, 0.14);
    border: 1px solid rgba(34, 197, 94, 0.4);
  }
  .up-next-badge.buffering {
    display: inline-block;
    color: #d8b4fe;
    background: rgba(168, 85, 247, 0.16);
    border: 1px solid rgba(168, 85, 247, 0.4);
  }
  .kbd-hints {
    color: var(--muted);
    font-size: 11px;
    letter-spacing: 0.06em;
    white-space: nowrap;
    flex-shrink: 0;
  }
  .kbd-hints kbd {
    background: rgba(255, 255, 255, 0.07);
    border: 1px solid rgba(255, 255, 255, 0.16);
    border-radius: 4px;
    padding: 1px 5px;
    font-family: inherit;
    color: var(--gold);
    margin: 0 2px;
  }

  /* HUD Toast */
  .hud-toast {
    position: fixed;
    bottom: 28px;
    left: 50%;
    transform: translateX(-50%);
    z-index: 60;
    background: rgba(16, 14, 11, 0.94);
    color: var(--amber-hi);
    border: 1px solid var(--gold-dim);
    border-radius: 999px;
    padding: 8px 18px;
    font-size: 12px;
    font-weight: 700;
    letter-spacing: 0.14em;
    text-transform: uppercase;
    opacity: 0;
    pointer-events: none;
    transition: opacity 0.22s ease;
  }
  .hud-toast.show { opacity: 1; }

  /* Portrait / Tablet Vertical Responsive Layout */
  @media (max-width: 980px) {
    .suggested-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  }
  @media (max-width: 860px), (orientation: portrait) {
    html, body { overflow-y: auto; }
    .deck-shell { height: auto; min-height: 100%; }
    .deck-stage {
      grid-template-columns: 1fr;
      gap: 18px;
    }
    .art-bezel { width: min(56vw, 260px); }
    .vu-bay { grid-template-columns: 1fr 1fr; gap: 10px; }
    .kbd-hints { display: none; }
  }
  @media (max-width: 520px) {
    .vu-bay { grid-template-columns: 1fr; }
    .brand-model { display: none; }
  }
</style>
</head>
<body>
<div id="hudToast" class="hud-toast"></div>

<div class="deck-shell">
  <div class="deck-frame">
    <header class="deck-header">
      <div class="brand-plate">
        <span class="power-led"></span>
        <span class="brand-name">LUMEI SOUND DECK</span>
        <span class="brand-model">ANALOG HI-FI MONITOR</span>
      </div>
      <div class="hw-pills">
        <span id="pillMode" class="hw-pill">STANDBY</span>
        <span id="pillNorm" class="hw-pill norm">NORM -14 LUFS</span>
        <span id="pillDock" class="hw-pill offline">&#9679; DOCK OFFLINE</span>
        <span id="pillRepeat" class="hw-pill repeat">REPEAT 1</span>
        <button id="btnDispOutput" class="hw-btn" type="button" onclick="toggleDisplayCastMenu()">&#128266; DOCK / WEB &#9662;</button>
        <button id="btnVizMode" class="hw-btn" type="button" onclick="cycleVizMode()">&#x1F39B; ANALOG VU</button>
        <button id="btnFullscreen" class="hw-btn" type="button" onclick="toggleFullscreen()">&#x26F6; FULLSCREEN</button>
      </div>
    </header>

    <div id="dispCastPopover" class="disp-cast-popover">
      <div class="disp-cast-head">
        <span>&#128225; AUDIO OUTPUT</span>
        <div style="display:flex;gap:5px;">
          <button id="btnDispCastScan" class="hw-btn" type="button" style="padding:3px 8px;font-size:10px;" onclick="scanDisplayCast()">&#8635; SCAN</button>
          <button class="hw-btn" type="button" style="padding:3px 7px;font-size:10px;" onclick="closeDisplayCastMenu()">&#10005;</button>
        </div>
      </div>
      <div id="dispCastList" class="disp-cast-list"></div>
      <div id="dispCastVolBox" class="disp-cast-vol-box">
        <span>VOL</span>
        <input id="dispCastVolSlider" type="range" min="0" max="100" step="1" value="50">
        <span id="dispCastVolPct" style="min-width:30px;text-align:right;">50%</span>
      </div>
    </div>

    <main class="deck-stage">
      <section class="art-column">
        <div class="art-bezel">
          <div class="art-inner">
            <img id="coverImg" alt="Album Cover">
            <div id="vinylFallback" class="vinyl-fallback">
              <svg id="vinylSvg" class="vinyl-svg" viewBox="0 0 200 200" xmlns="http://www.w3.org/2000/svg">
                <defs>
                  <radialGradient id="vinylDisc" cx="50%" cy="50%" r="50%">
                    <stop offset="0%" stop-color="#222"/>
                    <stop offset="38%" stop-color="#111"/>
                    <stop offset="68%" stop-color="#1d1d1f"/>
                    <stop offset="100%" stop-color="#09090b"/>
                  </radialGradient>
                  <radialGradient id="vinylLabel" cx="45%" cy="35%" r="60%">
                    <stop offset="0%" stop-color="#ffd080"/>
                    <stop offset="55%" stop-color="#e08b26"/>
                    <stop offset="100%" stop-color="#8c440b"/>
                  </radialGradient>
                </defs>
                <circle cx="100" cy="100" r="96" fill="url(#vinylDisc)" stroke="#2f2b25" stroke-width="2"/>
                <circle cx="100" cy="100" r="84" fill="none" stroke="rgba(255,255,255,0.06)" stroke-width="1"/>
                <circle cx="100" cy="100" r="72" fill="none" stroke="rgba(255,255,255,0.05)" stroke-width="1"/>
                <circle cx="100" cy="100" r="60" fill="none" stroke="rgba(255,255,255,0.06)" stroke-width="1"/>
                <circle cx="100" cy="100" r="48" fill="none" stroke="rgba(255,255,255,0.05)" stroke-width="1"/>
                <path d="M 30 58 A 82 82 0 0 1 70 22" fill="none" stroke="rgba(255,220,165,0.14)" stroke-width="6" stroke-linecap="round"/>
                <path d="M 170 142 A 82 82 0 0 1 130 178" fill="none" stroke="rgba(255,220,165,0.10)" stroke-width="5" stroke-linecap="round"/>
                <circle cx="100" cy="100" r="34" fill="url(#vinylLabel)" stroke="#4c2508" stroke-width="1.5"/>
                <text x="100" y="92" text-anchor="middle" font-size="8.5" font-weight="800" fill="#2b1204" letter-spacing="1.4">LUMEI</text>
                <text x="100" y="114" text-anchor="middle" font-size="6.5" font-weight="700" fill="#3a1905" letter-spacing="1">33&#x2153; RPM</text>
                <circle cx="100" cy="100" r="4.5" fill="#111" stroke="#d6b36e" stroke-width="1.2"/>
              </svg>
            </div>
            <div class="art-sheen"></div>
          </div>
        </div>

        <div class="meta-block">
          <div id="stateCaption" class="state-caption">STANDBY · READY FOR SIGNAL</div>
          <h1 id="trackTitle" class="track-title">Waiting for Music...</h1>
          <div id="trackArtist" class="track-artist">Control playback from /remote</div>
          <button id="btnRetryCurrent" class="retry-track-btn" type="button" onclick="retryCurrentTrack()">&#8635; RETRY CONNECTION</button>
          <div class="progress-wrap">
            <span id="timeCur" class="time-readout">0:00</span>
            <div class="seek-track-box">
              <div class="progress-track"><div id="progressFill" class="progress-fill"></div></div>
              <input id="displaySeekSlider" class="display-seek-slider" type="range" min="0" max="100" step="0.5" value="0" disabled aria-label="Seek track position">
            </div>
            <span id="timeDur" class="time-readout">0:00</span>
            <div class="disp-ctrl-group">
              <button id="btnDispPlayPause" class="disp-icon-btn" type="button" onclick="sendDisplayCmd('toggle_play', 'PLAY / PAUSE')" title="Play / Pause (Space)" aria-label="Play or Pause">
                <svg viewBox="0 0 16 16"><path d="M4 2.5v11l9.5-5.5L4 2.5z"/></svg>
              </button>
              <button id="btnDispNext" class="disp-icon-btn" type="button" onclick="sendDisplayCmd('skip', 'NEXT TRACK')" title="Next Track (Right Arrow)" aria-label="Next Track">
                <svg viewBox="0 0 16 16"><path d="M2.5 2.5v11L10.5 8l-8-5.5zm9 0h2v11h-2v-11z"/></svg>
              </button>
              <button id="btnDispSave" class="disp-icon-btn" type="button" onclick="saveCurrentFromDisplay()" title="Save WAV to Music Library" aria-label="Save Track" disabled>
                <svg viewBox="0 0 16 16"><path d="M7.25 2h1.5v6.4l2.3-2.3 1.06 1.06L8 11.27 3.89 7.16 4.95 6.1l2.3 2.3V2zM2.5 12.5h11V14h-11v-1.5z"/></svg>
              </button>
              <button id="btnDispRepeat" class="disp-icon-btn" type="button" onclick="toggleRepeatFromDisplay()" title="Repeat Current Track" aria-label="Repeat Track">
                <svg viewBox="0 0 16 16"><path d="M11.5 2.2 14.3 5l-2.8 2.8V5.9H4.6c-1 0-1.8.8-1.8 1.8v.6H1.3v-.6c0-1.8 1.5-3.3 3.3-3.3h6.9V2.2zm-7 11.6L1.7 11l2.8-2.8v1.9h6.9c1 0 1.8-.8 1.8-1.8v-.6h1.5v.6c0 1.8-1.5 3.3-3.3 3.3H4.5v2.2z"/></svg>
              </button>
            </div>
          </div>
        </div>
      </section>

      <section class="vu-column">
        <!-- Quick Add / Play Next Bar (Local Lossless First -> YouTube #1) -->
        <form class="quick-add-form" onsubmit="submitQuickAdd(event)">
          <input id="quickAddInput" class="quick-add-input" type="text"
                 placeholder="&#9889; เพิ่มเพลงด่วน (ค้น Local ก่อน &rarr; YouTube) พิมพ์ชื่อเพลงหรือวางลิงก์แล้วกด Enter..."
                 autocomplete="off">
          <button id="btnQuickAdd" class="quick-add-btn" type="submit">&#9889; ลัดคิว</button>
        </form>

        <!-- MODE 1: Analog VU Meters -->
        <div id="vizPanelVu" class="viz-panel active">
          <div class="vu-bay">
            <!-- LEFT VU METER -->
            <div class="vu-unit">
              <div class="vu-window">
                <div class="peak-led-wrap">
                  <span class="peak-label">PEAK</span>
                  <span id="peakLedL" class="peak-led"></span>
                </div>
                <svg id="vuSvgL" class="vu-svg" viewBox="0 0 320 202" xmlns="http://www.w3.org/2000/svg"></svg>
              </div>
              <div class="vu-caption-row">
                <span class="vu-ch">LEFT CHANNEL</span>
                <span id="dbReadoutL" class="vu-db">-20.0 dB</span>
              </div>
            </div>

            <!-- RIGHT VU METER -->
            <div class="vu-unit">
              <div class="vu-window">
                <div class="peak-led-wrap">
                  <span class="peak-label">PEAK</span>
                  <span id="peakLedR" class="peak-led"></span>
                </div>
                <svg id="vuSvgR" class="vu-svg" viewBox="0 0 320 202" xmlns="http://www.w3.org/2000/svg"></svg>
              </div>
              <div class="vu-caption-row">
                <span class="vu-ch">RIGHT CHANNEL</span>
                <span id="dbReadoutR" class="vu-db">-20.0 dB</span>
              </div>
            </div>
          </div>
        </div>

        <!-- MODE 2: VFD Spectrum Analyzer (18 Segmented Bars + Peak Hold) -->
        <div id="vizPanelVfd" class="viz-panel">
          <div class="canvas-unit">
            <div class="vfd-window">
              <canvas id="vfdCanvas" class="viz-canvas"></canvas>
            </div>
            <div class="vfd-scale-row">
              <span>60 Hz</span>
              <span>160 Hz</span>
              <span>400 Hz</span>
              <span>1 kHz</span>
              <span>2.5 kHz</span>
              <span>5 kHz</span>
            </div>
          </div>
        </div>

        <!-- MODE 3: Floating Notes & Warm Particles -->
        <div id="vizPanelNotes" class="viz-panel">
          <div class="canvas-unit">
            <div class="notes-window">
              <canvas id="notesCanvas" class="viz-canvas"></canvas>
            </div>
            <div class="vfd-scale-row">
              <span>AMBIENT RESONANCE FIELD</span>
              <span id="notesRmsTag">STEREO RMS REACTIVE</span>
            </div>
          </div>
        </div>

        <div class="vu-source-strip">
          <span>METER SOURCE: <strong id="vuSourceText">IDLE</strong></span>
          <span>SYNC CLOCK: <strong id="syncClockText">60 FPS BALLISTIC</strong></span>
        </div>
      </section>
    </main>

    <!-- Compact Suggested Next Strip (3-4 One-Tap Queue Cards) -->
    <section id="suggestedStrip" class="suggested-strip">
      <div class="suggested-head">
        <span>SUGGESTED NEXT</span>
        <span id="suggestedSub" class="suggested-sub">ONE-TAP ADD TO QUEUE</span>
      </div>
      <div id="suggestedGrid" class="suggested-grid"></div>
    </section>

    <footer class="deck-footer">
      <div class="up-next-box">
        <span class="up-next-tag">UP NEXT</span>
        <span id="upNextText" class="up-next-text">Queue is empty</span>
        <span id="upNextBadge" class="up-next-badge"></span>
        <button id="btnRetryUpNext" class="up-next-retry-btn" type="button" onclick="retryUpNextTrack()">&#8635; RETRY</button>
      </div>
      <div class="kbd-hints">
        <kbd>V</kbd> Visuals &middot; <kbd>F</kbd> Fullscreen &middot; <kbd>Space</kbd> Play/Pause &middot; <kbd>&rarr;</kbd> Next
      </div>
    </footer>
  </div>
</div>

<script>
(function () {
  // Build crisp vintage curved VU meter SVGs (-44 deg to +44 deg, -20 dB to +3 dB)
  const PIVOT_X = 160;
  const PIVOT_Y = 192;
  const ARC_R = 136;
  const MIN_DEG = -44;
  const MAX_DEG = 44;

  function dbToDeg(db) {
    const ratio = (db + 20) / 23; // -20..+3 -> 0..1
    return MIN_DEG + ratio * (MAX_DEG - MIN_DEG);
  }

  function polar(cx, cy, r, degFromTop) {
    const rad = (degFromTop - 90) * Math.PI / 180;
    return { x: cx + r * Math.cos(rad), y: cy + r * Math.sin(rad) };
  }

  function describeArc(cx, cy, r, startDeg, endDeg) {
    const s = polar(cx, cy, r, startDeg);
    const e = polar(cx, cy, r, endDeg);
    const large = (endDeg - startDeg) > 180 ? 1 : 0;
    return `M ${s.x.toFixed(2)} ${s.y.toFixed(2)} A ${r} ${r} 0 ${large} 1 ${e.x.toFixed(2)} ${e.y.toFixed(2)}`;
  }

  function buildVuMeter(svgEl, channelLetter) {
    const marks = [
      { db: -20, label: "-20", red: false },
      { db: -10, label: "-10", red: false },
      { db: -7,  label: "-7",  red: false },
      { db: -5,  label: "-5",  red: false },
      { db: -3,  label: "-3",  red: false },
      { db: 0,   label: "0",   red: false },
      { db: 1,   label: "+1",  red: true  },
      { db: 2,   label: "+2",  red: true  },
      { db: 3,   label: "+3",  red: true  },
    ];
    const minorDbs = [-15, -12, -8, -6, -4, -2, -1, 0.5, 1.5, 2.5];

    let parts = [];
    // Black arc (-20 to 0 dB) and Red overload arc (0 to +3 dB)
    parts.push(`<path d="${describeArc(PIVOT_X, PIVOT_Y, ARC_R, dbToDeg(-20), dbToDeg(0))}" fill="none" stroke="#241608" stroke-width="2.4"/>`);
    parts.push(`<path d="${describeArc(PIVOT_X, PIVOT_Y, ARC_R, dbToDeg(0), dbToDeg(3))}" fill="none" stroke="#c81e1e" stroke-width="5.2"/>`);
    parts.push(`<path d="${describeArc(PIVOT_X, PIVOT_Y, ARC_R - 18, dbToDeg(-20), dbToDeg(3))}" fill="none" stroke="rgba(36,22,8,0.22)" stroke-width="1"/>`);

    // Minor ticks
    minorDbs.forEach((db) => {
      const deg = dbToDeg(db);
      const p1 = polar(PIVOT_X, PIVOT_Y, ARC_R - 6, deg);
      const p2 = polar(PIVOT_X, PIVOT_Y, ARC_R + 1, deg);
      const col = db > 0 ? "#c81e1e" : "#2b1908";
      parts.push(`<line x1="${p1.x.toFixed(1)}" y1="${p1.y.toFixed(1)}" x2="${p2.x.toFixed(1)}" y2="${p2.y.toFixed(1)}" stroke="${col}" stroke-width="1.3"/>`);
    });

    // Major ticks + labels
    marks.forEach((m) => {
      const deg = dbToDeg(m.db);
      const p1 = polar(PIVOT_X, PIVOT_Y, ARC_R - 11, deg);
      const p2 = polar(PIVOT_X, PIVOT_Y, ARC_R + 3, deg);
      const pt = polar(PIVOT_X, PIVOT_Y, ARC_R + 16, deg);
      const col = m.red ? "#b91c1c" : "#221306";
      parts.push(`<line x1="${p1.x.toFixed(1)}" y1="${p1.y.toFixed(1)}" x2="${p2.x.toFixed(1)}" y2="${p2.y.toFixed(1)}" stroke="${col}" stroke-width="2.2"/>`);
      parts.push(`<text x="${pt.x.toFixed(1)}" y="${pt.y.toFixed(1)}" text-anchor="middle" dominant-baseline="middle" font-size="11.5" font-weight="800" fill="${col}" font-family="Segoe UI, Arial, sans-serif">${m.label}</text>`);
    });

    // Vintage VU silkscreen emblem
    parts.push(`<text x="160" y="122" text-anchor="middle" font-size="22" font-weight="900" fill="#231407" letter-spacing="2" opacity="0.88">VU</text>`);
    parts.push(`<text x="160" y="139" text-anchor="middle" font-size="9" font-weight="700" fill="#3a200a" letter-spacing="2.2">CH-${channelLetter} &middot; dB</text>`);

    // Needle shadow + needle group rotated around (PIVOT_X, PIVOT_Y)
    parts.push(`
      <g id="needleShadow${channelLetter}" transform="rotate(${MIN_DEG} ${PIVOT_X} ${PIVOT_Y})" opacity="0.28">
        <line x1="${PIVOT_X + 3}" y1="${PIVOT_Y + 2}" x2="${PIVOT_X + 3}" y2="${PIVOT_Y - ARC_R - 4}" stroke="#2a1204" stroke-width="3.2" stroke-linecap="round"/>
      </g>
      <g id="needle${channelLetter}" transform="rotate(${MIN_DEG} ${PIVOT_X} ${PIVOT_Y})">
        <line x1="${PIVOT_X}" y1="${PIVOT_Y}" x2="${PIVOT_X}" y2="${PIVOT_Y - ARC_R - 6}" stroke="#1a1410" stroke-width="2.5" stroke-linecap="round"/>
        <line x1="${PIVOT_X}" y1="${PIVOT_Y - ARC_R + 22}" x2="${PIVOT_X}" y2="${PIVOT_Y - ARC_R - 6}" stroke="#c81e1e" stroke-width="2.2" stroke-linecap="round"/>
      </g>
      <circle cx="${PIVOT_X}" cy="${PIVOT_Y}" r="14" fill="#1c1916" stroke="#b6914c" stroke-width="2"/>
      <circle cx="${PIVOT_X}" cy="${PIVOT_Y}" r="5" fill="#d6b36e"/>
    `);

    svgEl.innerHTML = parts.join("");
  }

  buildVuMeter(document.getElementById("vuSvgL"), "L");
  buildVuMeter(document.getElementById("vuSvgR"), "R");

  const needleL = document.getElementById("needleL");
  const needleR = document.getElementById("needleR");
  const shadowL = document.getElementById("needleShadowL");
  const shadowR = document.getElementById("needleShadowR");
  const peakLedL = document.getElementById("peakLedL");
  const peakLedR = document.getElementById("peakLedR");
  const dbReadoutL = document.getElementById("dbReadoutL");
  const dbReadoutR = document.getElementById("dbReadoutR");

  // State & Sync Clock
  let lastState = null;
  let lastPollPerf = performance.now();
  let vuData = { track_version_id: -1, ready: false, hz: 10, left: [], right: [], bands: [], mode: "" };
  let vuFetchedVersion = -1;
  let vuFetchInFlight = false;
  let coverKey = "";
  let suggestedFetchedKey = "";
  let suggestedFetchInFlight = false;
  const queuedSuggestedTargets = new Set();
  let isDisplayDragging = false;
  let displaySeekLockUntil = 0;
  let displayPendingSeekPos = 0;

  const ICON_PLAY_SVG = '<svg viewBox="0 0 16 16"><path d="M4 2.5v11l9.5-5.5L4 2.5z"/></svg>';
  const ICON_PAUSE_SVG = '<svg viewBox="0 0 16 16"><path d="M3.5 2.5h3.2v11H3.5v-11zm5.8 0h3.2v11H9.3v-11z"/></svg>';
  const ICON_SAVE_SVG = '<svg viewBox="0 0 16 16"><path d="M7.25 2h1.5v6.4l2.3-2.3 1.06 1.06L8 11.27 3.89 7.16 4.95 6.1l2.3 2.3V2zM2.5 12.5h11V14h-11v-1.5z"/></svg>';
  const ICON_SAVED_SVG = '<svg viewBox="0 0 16 16"><path d="M6.4 11.6 2.9 8.1l1.1-1.1 2.4 2.4 5.6-5.6 1.1 1.1-6.7 6.7z"/></svg>';
  let savedDispVersionId = -1;

  (function initDisplaySeekSlider() {
    const slider = document.getElementById("displaySeekSlider");
    if (!slider) return;
    const startDrag = () => { isDisplayDragging = true; };
    const releaseSafety = () => { setTimeout(() => { isDisplayDragging = false; }, 120); };

    slider.addEventListener("pointerdown", startDrag);
    slider.addEventListener("touchstart", startDrag, { passive: true });
    slider.addEventListener("mousedown", startDrag);
    slider.addEventListener("pointercancel", releaseSafety);
    slider.addEventListener("touchend", releaseSafety, { passive: true });

    slider.addEventListener("input", () => {
      isDisplayDragging = true;
      const val = parseFloat(slider.value);
      const maxVal = parseFloat(slider.max) || 0;
      if (isFinite(val) && val >= 0) {
        displayPendingSeekPos = val;
        document.getElementById("timeCur").textContent = formatTime(val);
        const pct = maxVal > 0 ? Math.min(100, Math.max(0, (val / maxVal) * 100)) : 0;
        document.getElementById("progressFill").style.width = `${pct.toFixed(2)}%`;
      }
    });

    slider.addEventListener("change", () => {
      const targetPos = parseFloat(slider.value);
      isDisplayDragging = false;
      displaySeekLockUntil = performance.now() + 2500;
      if (isFinite(targetPos) && targetPos >= 0) {
        displayPendingSeekPos = targetPos;
        sendDisplayCmd({ action: "seek", position: targetPos }, "SEEK \u2192 " + formatTime(targetPos));
      }
    });
  })();

  // 3-Mode Visualization Switcher (persisted in localStorage)
  const VIZ_MODES = [
    { id: "vu",    btn: "\uD83C\uDF9B ANALOG VU",      hud: "MODE: ANALOG VU METERS" },
    { id: "vfd",   btn: "\uD83D\uDCCA VFD SPECTRUM",   hud: "MODE: VFD SPECTRUM ANALYZER" },
    { id: "notes", btn: "\u266A FLOATING NOTES",       hud: "MODE: FLOATING NOTES" },
  ];
  let vizMode = "vu";
  try {
    const saved = localStorage.getItem("lumei_display_viz_mode");
    if (saved && VIZ_MODES.some((m) => m.id === saved)) vizMode = saved;
  } catch (e) {}

  function applyVizMode(modeId, announce) {
    vizMode = modeId;
    try { localStorage.setItem("lumei_display_viz_mode", vizMode); } catch (e) {}
    document.getElementById("vizPanelVu").classList.toggle("active", vizMode === "vu");
    document.getElementById("vizPanelVfd").classList.toggle("active", vizMode === "vfd");
    document.getElementById("vizPanelNotes").classList.toggle("active", vizMode === "notes");
    const info = VIZ_MODES.find((m) => m.id === vizMode) || VIZ_MODES[0];
    const btn = document.getElementById("btnVizMode");
    if (btn) btn.textContent = info.btn;
    if (announce) showHud(info.hud);
  }

  window.cycleVizMode = function () {
    const idx = VIZ_MODES.findIndex((m) => m.id === vizMode);
    const next = VIZ_MODES[(idx + 1) % VIZ_MODES.length];
    applyVizMode(next.id, true);
  };

  // Ballistic needle state (0..100)
  let dispL = 0;
  let dispR = 0;
  let peakHoldL = 0;
  let peakHoldR = 0;

  // VFD Spectrum Analyzer state (18 segmented bars + 0.5s Peak Hold)
  const VFD_BARS = 18;
  const vfdLevels = new Float32Array(VFD_BARS);
  const vfdPeaks = new Float32Array(VFD_BARS);
  const vfdPeakHoldUntil = new Float64Array(VFD_BARS);
  const vfdPeakVel = new Float32Array(VFD_BARS);
  const vfdCanvas = document.getElementById("vfdCanvas");
  const vfdCtx = vfdCanvas ? vfdCanvas.getContext("2d") : null;

  // Floating Notes & Warm Particles state
  const notesCanvas = document.getElementById("notesCanvas");
  const notesCtx = notesCanvas ? notesCanvas.getContext("2d") : null;
  const NOTE_GLYPHS = ["\u266A", "\u266B", "\u266C", "\u2669"];
  const floatItems = [];
  let lastFramePerf = performance.now();
  let noteSpawnAccum = 0;

  function syncCanvasSize(canvas) {
    if (!canvas) return { w: 0, h: 0 };
    const rect = canvas.getBoundingClientRect();
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const tw = Math.max(1, Math.floor(rect.width * dpr));
    const th = Math.max(1, Math.floor(rect.height * dpr));
    if (canvas.width !== tw || canvas.height !== th) {
      canvas.width = tw;
      canvas.height = th;
    }
    return { w: tw, h: th, dpr };
  }

  function renderVfdSpectrum(nowPerf, dtSec, isPlaying, curTime, rmsAvg) {
    if (!vfdCtx || !vfdCanvas) return;
    const { w, h, dpr } = syncCanvasSize(vfdCanvas);
    if (w < 10 || h < 10) return;

    // Compute 18 target bar heights (0..100)
    const targets = new Float32Array(VFD_BARS);
    if (isPlaying) {
      const hasRealBands = (
        lastState && lastState.stream_mode === "WAV" &&
        vuData.ready && vuData.track_version_id === lastState.track_version_id &&
        Array.isArray(vuData.bands) && vuData.bands.length > 0
      );
      if (hasRealBands) {
        const idxF = curTime * (vuData.hz || 10);
        const i0 = Math.max(0, Math.min(vuData.bands.length - 1, Math.floor(idxF)));
        const i1 = Math.min(vuData.bands.length - 1, i0 + 1);
        const frac = idxF - Math.floor(idxF);
        const b0 = vuData.bands[i0];
        const b1 = vuData.bands[i1];
        const bandCount = b0.length;
        for (let i = 0; i < VFD_BARS; i++) {
          const pos = (i / (VFD_BARS - 1)) * (bandCount - 1);
          const k0 = Math.floor(pos);
          const k1 = Math.min(bandCount - 1, k0 + 1);
          const kf = pos - k0;
          const v0 = b0[k0] + (b1[k0] - b0[k0]) * frac;
          const v1 = b0[k1] + (b1[k1] - b0[k1]) * frac;
          const interp = v0 + (v1 - v0) * kf;
          const shimmer = 2.8 * Math.sin(nowPerf * 0.009 + i * 0.85);
          targets[i] = Math.max(2, Math.min(100, interp + shimmer));
        }
      } else {
        // Gentle Spectral Simulation for HLS-AAC or while analyzing
        const t = nowPerf * 0.001;
        const energy = Math.max(0.28, rmsAvg / 100);
        for (let i = 0; i < VFD_BARS; i++) {
          const arch = 1.0 - 0.32 * Math.abs((i - 6) / 12);
          const wave = 0.55 + 0.25 * Math.sin(t * (2.6 + i * 0.27) + i * 0.7) + 0.2 * Math.cos(t * (4.1 - i * 0.14) + i);
          targets[i] = Math.max(4, Math.min(96, wave * arch * energy * 105));
        }
      }
    }

    // Update bar smoothing + 500ms Peak Hold with gravity fall
    for (let i = 0; i < VFD_BARS; i++) {
      const tgt = targets[i];
      vfdLevels[i] += (tgt - vfdLevels[i]) * (tgt > vfdLevels[i] ? 0.36 : 0.14);
      if (vfdLevels[i] < 0.4) vfdLevels[i] = 0;

      if (vfdLevels[i] >= vfdPeaks[i]) {
        vfdPeaks[i] = vfdLevels[i];
        vfdPeakHoldUntil[i] = nowPerf + 500;
        vfdPeakVel[i] = 0;
      } else if (nowPerf >= vfdPeakHoldUntil[i]) {
        vfdPeakVel[i] += 135 * dtSec;
        vfdPeaks[i] = Math.max(vfdLevels[i], vfdPeaks[i] - vfdPeakVel[i] * dtSec);
      }
    }

    // Draw recessed '90s VFD segmented bars
    vfdCtx.clearRect(0, 0, w, h);
    const padX = Math.round(14 * dpr);
    const padY = Math.round(14 * dpr);
    const usableW = w - padX * 2;
    const usableH = h - padY * 2;
    const segRows = 16;
    const gapX = Math.max(3, Math.round(5 * dpr));
    const barW = Math.max(4, (usableW - gapX * (VFD_BARS - 1)) / VFD_BARS);
    const gapY = Math.max(2, Math.round(3 * dpr));
    const segH = Math.max(3, (usableH - gapY * (segRows - 1)) / segRows);

    // Subtle horizontal VFD glass gridlines
    vfdCtx.strokeStyle = "rgba(46, 232, 165, 0.06)";
    vfdCtx.lineWidth = Math.max(1, dpr * 0.75);
    for (let r = 0; r <= 4; r++) {
      const gy = padY + (usableH * r) / 4;
      vfdCtx.beginPath();
      vfdCtx.moveTo(padX, gy);
      vfdCtx.lineTo(w - padX, gy);
      vfdCtx.stroke();
    }

    for (let i = 0; i < VFD_BARS; i++) {
      const x = padX + i * (barW + gapX);
      const litSegs = Math.round((vfdLevels[i] / 100) * segRows);
      const peakSeg = Math.min(segRows - 1, Math.floor((vfdPeaks[i] / 100) * segRows));

      for (let s = 0; s < segRows; s++) {
        const y = padY + usableH - (s + 1) * segH - s * gapY;
        const isLit = s < litSegs;
        const isPeakCap = vfdPeaks[i] > 2.5 && s === peakSeg;

        let litColor = "#2ee8a5"; // Mint-cyan VFD lower band
        let glowColor = "rgba(46, 232, 165, 0.45)";
        if (s >= segRows - 3) {
          litColor = "#ff3b3b"; // Crimson overload peak
          glowColor = "rgba(255, 59, 59, 0.65)";
        } else if (s >= segRows - 6) {
          litColor = "#ffbe3b"; // Warm amber-yellow upper mid
          glowColor = "rgba(255, 190, 59, 0.52)";
        }

        if (isLit || isPeakCap) {
          vfdCtx.fillStyle = isPeakCap ? (s >= segRows - 3 ? "#ff5252" : "#ffe08a") : litColor;
          vfdCtx.shadowColor = glowColor;
          vfdCtx.shadowBlur = isPeakCap ? 10 * dpr : 6 * dpr;
        } else {
          vfdCtx.fillStyle = "rgba(255, 255, 255, 0.045)";
          vfdCtx.shadowBlur = 0;
        }
        vfdCtx.fillRect(x, y, barW, segH);
      }
    }
    vfdCtx.shadowBlur = 0;
  }

  function renderFloatingNotes(nowPerf, dtSec, isPlaying, rmsAvg) {
    if (!notesCtx || !notesCanvas) return;
    const { w, h, dpr } = syncCanvasSize(notesCanvas);
    if (w < 10 || h < 10) return;

    const energy = isPlaying ? Math.max(0.08, rmsAvg / 100) : 0;
    const rmsTag = document.getElementById("notesRmsTag");
    if (rmsTag) {
      rmsTag.textContent = isPlaying ? `STEREO RMS ${Math.round(rmsAvg)}%` : "PAUSED · GENTLE FADE";
    }

    // Spawn warm golden particles & musical notes proportionally to Stereo RMS
    if (isPlaying) {
      const spawnRate = 2.2 + energy * 9.5; // items per second
      noteSpawnAccum += spawnRate * dtSec;
      while (noteSpawnAccum >= 1 && floatItems.length < 55) {
        noteSpawnAccum -= 1;
        const isNote = Math.random() < (0.38 + energy * 0.22);
        floatItems.push({
          isNote,
          glyph: NOTE_GLYPHS[Math.floor(Math.random() * NOTE_GLYPHS.length)],
          x: (0.06 + Math.random() * 0.88) * w,
          y: h + (12 + Math.random() * 24) * dpr,
          vy: (24 + Math.random() * 34 + energy * 48) * dpr,
          amp: (10 + Math.random() * 22) * dpr,
          freq: 0.9 + Math.random() * 1.4,
          phase: Math.random() * Math.PI * 2,
          size: (isNote ? (15 + Math.random() * 15 + energy * 10) : (2.2 + Math.random() * 4.5 + energy * 3)) * dpr,
          alpha: 0.0,
          maxAlpha: isNote ? (0.55 + energy * 0.4) : (0.35 + energy * 0.45),
          hue: 32 + Math.random() * 16, // Warm amber-gold
          born: nowPerf * 0.001,
        });
      }
    }

    notesCtx.clearRect(0, 0, w, h);

    // Subtle warm ambient bottom glow reacting to RMS
    const glowAlpha = isPlaying ? (0.08 + energy * 0.18) : 0.03;
    const grad = notesCtx.createRadialGradient(w * 0.5, h * 1.05, 10, w * 0.5, h * 0.9, Math.max(w, h) * 0.72);
    grad.addColorStop(0, `rgba(255, 168, 56, ${glowAlpha.toFixed(3)})`);
    grad.addColorStop(1, "rgba(0, 0, 0, 0)");
    notesCtx.fillStyle = grad;
    notesCtx.fillRect(0, 0, w, h);

    const tSec = nowPerf * 0.001;
    for (let i = floatItems.length - 1; i >= 0; i--) {
      const p = floatItems[i];
      const speedMul = isPlaying ? (0.65 + energy * 0.9) : 0.28;
      p.y -= p.vy * speedMul * dtSec;

      if (isPlaying) {
        if (p.y > h * 0.22) {
          p.alpha = Math.min(p.maxAlpha, p.alpha + dtSec * 1.6);
        } else {
          p.alpha = Math.max(0, p.alpha - dtSec * 1.5);
        }
      } else {
        p.alpha = Math.max(0, p.alpha - dtSec * 0.9);
      }

      if (p.y < -36 * dpr || (!isPlaying && p.alpha <= 0.01)) {
        floatItems.splice(i, 1);
        continue;
      }

      const driftX = p.x + Math.sin((tSec - p.born) * p.freq + p.phase) * p.amp;
      notesCtx.save();
      notesCtx.globalAlpha = p.alpha;
      if (p.isNote) {
        notesCtx.font = `700 ${Math.round(p.size)}px "Segoe UI Symbol", "Segoe UI", Arial, sans-serif`;
        notesCtx.fillStyle = `hsl(${p.hue}, 95%, ${Math.round(66 + energy * 16)}%)`;
        notesCtx.shadowColor = `hsla(${p.hue}, 100%, 58%, 0.75)`;
        notesCtx.shadowBlur = (8 + energy * 12) * dpr;
        notesCtx.textAlign = "center";
        notesCtx.textBaseline = "middle";
        notesCtx.fillText(p.glyph, driftX, p.y);
      } else {
        notesCtx.fillStyle = `hsl(${p.hue}, 96%, 72%)`;
        notesCtx.shadowColor = `hsla(${p.hue}, 100%, 60%, 0.85)`;
        notesCtx.shadowBlur = (6 + energy * 10) * dpr;
        notesCtx.beginPath();
        notesCtx.arc(driftX, p.y, p.size, 0, Math.PI * 2);
        notesCtx.fill();
      }
      notesCtx.restore();
    }
  }

  function formatTime(sec) {
    if (typeof sec !== "number" || !isFinite(sec) || sec < 0) return "0:00";
    const total = Math.floor(sec);
    const hrs = Math.floor(total / 3600);
    const mins = Math.floor((total % 3600) / 60);
    const secs = total % 60;
    const pad = (n) => (n < 10 ? "0" + n : String(n));
    return hrs > 0 ? `${hrs}:${pad(mins)}:${pad(secs)}` : `${mins}:${pad(secs)}`;
  }

  function showHud(msg) {
    const el = document.getElementById("hudToast");
    el.textContent = msg;
    el.classList.add("show");
    clearTimeout(el._t);
    el._t = setTimeout(() => el.classList.remove("show"), 1600);
  }

  function showVinylFallback() {
    document.getElementById("coverImg").style.display = "none";
    document.getElementById("vinylFallback").style.display = "flex";
  }

  function updateCoverArt(state) {
    const track = state.current_track;
    const img = document.getElementById("coverImg");
    const vinyl = document.getElementById("vinylFallback");
    const vinylSvg = document.getElementById("vinylSvg");

    if (vinylSvg) {
      vinylSvg.classList.toggle("spinning", state.status === "playing");
    }

    if (!track) {
      coverKey = "";
      showVinylFallback();
      return;
    }

    const nextKey = `${track.id}:${state.track_version_id}:${track.source}:${state.youtube_video_id || ""}`;
    if (nextKey === coverKey) return;
    coverKey = nextKey;

    if (track.source === "youtube" && state.youtube_video_id) {
      const vid = state.youtube_video_id;
      img.dataset.fallbackStage = "0";
      img.onload = () => {
        // YouTube returns a 120x90 grey placeholder when maxresdefault doesn't exist
        if (img.dataset.fallbackStage === "0" && img.naturalWidth <= 120) {
          img.dataset.fallbackStage = "1";
          img.src = `https://i.ytimg.com/vi/${vid}/hqdefault.jpg`;
          return;
        }
        img.style.display = "block";
        vinyl.style.display = "none";
      };
      img.onerror = () => {
        if (img.dataset.fallbackStage === "0") {
          img.dataset.fallbackStage = "1";
          img.src = `https://i.ytimg.com/vi/${vid}/hqdefault.jpg`;
        } else {
          showVinylFallback();
        }
      };
      img.src = `https://i.ytimg.com/vi/${vid}/maxresdefault.jpg`;
    } else if (track.source === "local") {
      img.onload = () => {
        img.style.display = "block";
        vinyl.style.display = "none";
      };
      img.onerror = () => showVinylFallback();
      img.src = `/api/display/cover?v=${state.track_version_id}&_=${Date.now()}`;
    } else {
      showVinylFallback();
    }
  }

  async function fetchVuEnvelope(versionId) {
    if (vuFetchInFlight) return;
    vuFetchInFlight = true;
    try {
      const res = await fetch("/api/display/vu?_=" + Date.now(), { cache: "no-store" });
      if (res.ok) {
        const data = await res.json();
        vuData = data;
        if (data.ready && data.track_version_id === versionId) {
          vuFetchedVersion = versionId;
        }
      }
    } catch (e) {
      // retry on next state poll
    } finally {
      vuFetchInFlight = false;
    }
  }

  function escapeDisplayHtml(text) {
    const d = document.createElement("div");
    d.textContent = text || "";
    return d.innerHTML;
  }

  function renderSuggestedStrip(items, mode) {
    const strip = document.getElementById("suggestedStrip");
    const grid = document.getElementById("suggestedGrid");
    const sub = document.getElementById("suggestedSub");
    if (!strip || !grid) return;

    if (!Array.isArray(items) || items.length === 0) {
      strip.classList.remove("visible");
      grid.innerHTML = "";
      return;
    }

    if (sub) {
      sub.textContent = mode === "local" ? "FROM YOUR LOCAL LIBRARY · TAP TO QUEUE" : "RELATED TRACKS · TAP TO QUEUE";
    }
    grid.innerHTML = "";
    items.slice(0, 4).forEach((item) => {
      const already = queuedSuggestedTargets.has(item.target);
      const card = document.createElement("button");
      card.type = "button";
      card.className = "sug-card" + (already ? " queued" : "");
      card.disabled = already;

      const thumbHtml = item.thumbnail
        ? `<img class="sug-thumb" src="${escapeDisplayHtml(item.thumbnail)}" alt="" loading="lazy">`
        : `<div class="sug-thumb-local">&#9834;</div>`;
      const infoParts = [item.artist || "", item.duration || ""].filter(Boolean).join(" · ");
      card.innerHTML = `
        ${thumbHtml}
        <div class="sug-meta">
          <div class="sug-title">${escapeDisplayHtml(item.title)}</div>
          <div class="sug-info">${escapeDisplayHtml(infoParts)}</div>
        </div>
        <span class="sug-act">${already ? "&#10003; QUEUED" : "+"}</span>
      `;
      card.onclick = async () => {
        if (card.disabled) return;
        card.disabled = true;
        const actEl = card.querySelector(".sug-act");
        if (actEl) actEl.textContent = "...";
        try {
          const res = await fetch("/api/command", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              action: "add_queue",
              track: {
                title: item.title,
                artist: item.artist || (item.source === "youtube" ? "YouTube" : "Local Lossless"),
                source: item.source,
                target: item.target,
                duration: item.duration || ""
              }
            })
          });
          if (res.ok) {
            queuedSuggestedTargets.add(item.target);
            card.classList.add("queued");
            if (actEl) actEl.innerHTML = "&#10003; QUEUED";
            lastState = await res.json();
            lastPollPerf = performance.now();
            renderTelemetry(lastState);
            showHud("QUEUED: " + (item.title || "").slice(0, 28));
          } else {
            card.disabled = false;
            if (actEl) actEl.textContent = "+";
            showHud("QUEUE FAILED");
          }
        } catch (err) {
          card.disabled = false;
          if (actEl) actEl.textContent = "+";
          showHud("SERVER OFFLINE");
        }
      };
      grid.appendChild(card);
    });
    strip.classList.add("visible");
  }

  async function fetchSuggestedOnce(fetchKey) {
    if (suggestedFetchInFlight) return;
    suggestedFetchInFlight = true;
    try {
      const res = await fetch("/api/display/suggested?_=" + Date.now(), { cache: "no-store" });
      if (res.ok) {
        const data = await res.json();
        suggestedFetchedKey = fetchKey;
        renderSuggestedStrip(data.items || [], data.mode || "");
      }
    } catch (e) {
      // silent fallback
    } finally {
      suggestedFetchInFlight = false;
    }
  }

  function renderTelemetry(state) {
    const pillMode = document.getElementById("pillMode");
    const pillNorm = document.getElementById("pillNorm");
    const pillDock = document.getElementById("pillDock");
    const pillRepeat = document.getElementById("pillRepeat");
    const btnDispOutput = document.getElementById("btnDispOutput");
    const activeCastList = Array.isArray(state.active_cast_devices) ? state.active_cast_devices : [];
    const isCastMode = activeCastList.length > 0;
    const isWebOn = state.web_enabled !== false;

    if (btnDispOutput) {
      btnDispOutput.classList.toggle("cast-active", isCastMode);
      const summary = (state.output_summary || (isCastMode ? (state.cast_name || "CAST") : "DOCK / WEB")).toUpperCase();
      btnDispOutput.innerHTML = isCastMode
        ? `&#128225; ${escapeDisplayHtml(summary.slice(0, 18))} &#9662;`
        : `&#128266; ${escapeDisplayHtml(summary.slice(0, 14))} &#9662;`;
    }
    const dispVolBox = document.getElementById("dispCastVolBox");
    const dispVolSlider = document.getElementById("dispCastVolSlider");
    const dispVolPct = document.getElementById("dispCastVolPct");
    if (dispVolBox) {
      dispVolBox.style.display = activeCastList.length > 1 ? "flex" : "none";
      if (activeCastList.length > 1 && dispVolSlider && !isDispCastVolDragging && typeof state.cast_volume === "number") {
        const pct = Math.round(state.cast_volume * 100);
        dispVolSlider.value = String(pct);
        if (dispVolPct) dispVolPct.textContent = `${pct}%`;
      }
    }
    const caption = document.getElementById("stateCaption");
    const titleEl = document.getElementById("trackTitle");
    const artistEl = document.getElementById("trackArtist");
    const upNextText = document.getElementById("upNextText");
    const upNextBadge = document.getElementById("upNextBadge");
    const btnRetryCurrent = document.getElementById("btnRetryCurrent");
    const btnRetryUpNext = document.getElementById("btnRetryUpNext");
    const btnDispPlayPause = document.getElementById("btnDispPlayPause");
    const btnDispSave = document.getElementById("btnDispSave");
    const btnDispRepeat = document.getElementById("btnDispRepeat");
    const dispSeekSlider = document.getElementById("displaySeekSlider");
    const vuSourceText = document.getElementById("vuSourceText");

    if (btnDispPlayPause) {
      btnDispPlayPause.innerHTML = state.status === "playing" ? ICON_PAUSE_SVG : ICON_PLAY_SVG;
    }
    if (btnDispRepeat) {
      btnDispRepeat.classList.toggle("active", !!state.repeat_one);
      btnDispRepeat.title = state.repeat_one ? "Repeat 1: ON (Click to disable)" : "Repeat Current Track";
    }
    if (btnDispSave) {
      const canSave = !!(
        state.current_track &&
        state.current_track.source === "youtube" &&
        state.stream_mode === "WAV" &&
        (state.status === "playing" || state.status === "paused")
      );
      if (canSave && savedDispVersionId === state.track_version_id) {
        btnDispSave.disabled = true;
        btnDispSave.classList.add("saved");
        btnDispSave.innerHTML = ICON_SAVED_SVG;
        btnDispSave.title = "Saved to Music Library";
      } else if (canSave) {
        btnDispSave.disabled = false;
        btnDispSave.classList.remove("saved");
        btnDispSave.innerHTML = ICON_SAVE_SVG;
        btnDispSave.title = "Save WAV to Music Library";
      } else {
        btnDispSave.disabled = true;
        btnDispSave.classList.remove("saved");
        btnDispSave.innerHTML = ICON_SAVE_SVG;
        btnDispSave.title = state.current_track && state.current_track.source === "local"
          ? "Already in Local Library"
          : "Save available in WAV mode";
      }
    }
    if (dispSeekSlider) {
      const canSeek = !!(
        state.current_track &&
        state.stream_mode === "WAV" &&
        (state.status === "playing" || state.status === "paused") &&
        typeof state.duration === "number" &&
        state.duration > 0
      );
      dispSeekSlider.disabled = !canSeek;
      if (canSeek) {
        dispSeekSlider.max = String(state.duration);
      }
    }

    pillMode.className = "hw-pill";
    if (state.current_track) {
      if (state.stream_mode === "HLS-AAC") {
        pillMode.classList.add("hls");
        pillMode.textContent = "APPLE NATIVE HLS · 256K AAC";
      } else {
        pillMode.classList.add("pcm");
        pillMode.textContent = "PCM 16-BIT / 44.1 kHz";
      }
    } else {
      pillMode.textContent = "STANDBY";
    }

    pillDock.className = "hw-pill";
    if (isCastMode) {
      pillDock.classList.add("armed");
      pillDock.innerHTML = "&#9679; CAST READY";
    } else if (state.player_online && state.player_armed) {
      pillDock.classList.add("armed");
      pillDock.innerHTML = "&#9679; DOCK ARMED";
    } else if (state.player_online) {
      pillDock.classList.add("warn");
      pillDock.innerHTML = "&#9888; TAP ARM";
    } else {
      pillDock.classList.add("offline");
      pillDock.innerHTML = "&#9679; DOCK OFFLINE";
    }

    if (pillNorm) {
      pillNorm.className = "hw-pill";
      if (state.current_track && state.current_normalized) {
        pillNorm.classList.add("norm");
        pillNorm.style.display = "inline-block";
        pillNorm.textContent = "NORM -14 LUFS";
      } else if (state.current_track && state.stream_mode === "WAV") {
        pillNorm.classList.add("bitperfect");
        pillNorm.style.display = "inline-block";
        pillNorm.textContent = "BIT-PERFECT";
      } else {
        pillNorm.style.display = "none";
      }
    }

    pillRepeat.style.display = state.repeat_one ? "inline-block" : "none";

    if (state.current_track) {
      const t = state.current_track;
      const srcTag = t.cache_hit ? `LOCAL CACHE (${t.cached_format || "FILE"})` : (t.source || "").toUpperCase();
      titleEl.textContent = t.title || "Untitled";
      artistEl.textContent = `${t.artist || "Unknown"} · ${srcTag}`;
      if (state.status === "playing") {
        caption.textContent = "NOW PLAYING · ANALOG OUTPUT ACTIVE";
      } else if (state.status === "buffering") {
        caption.textContent = "BUFFERING · PREPARING BIT-PERFECT SIGNAL";
      } else if (state.status === "paused") {
        caption.textContent = "PAUSED · SIGNAL HELD";
      } else if (state.status === "error") {
        caption.textContent = `SIGNAL ERROR · ${state.last_error || "CONNECTION FAILED"}`;
      } else {
        caption.textContent = "STANDBY · READY FOR SIGNAL";
      }
      if (btnRetryCurrent) {
        btnRetryCurrent.style.display = state.status === "error" ? "inline-block" : "none";
      }
    } else {
      titleEl.textContent = "Waiting for Music...";
      artistEl.textContent = "Select a track from /remote";
      caption.textContent = "STANDBY · READY FOR SIGNAL";
      if (btnRetryCurrent) btnRetryCurrent.style.display = "none";
    }

    if (state.status === "playing") {
      if (state.stream_mode === "WAV" && vuData.ready && vuData.track_version_id === state.track_version_id) {
        vuSourceText.textContent = "REAL STEREO RMS (WAV 10 Hz)";
      } else if (state.stream_mode === "HLS-AAC") {
        vuSourceText.textContent = "HLS GENTLE ANALOG SIM";
      } else {
        vuSourceText.textContent = "ANALYZING STEREO ENVELOPE...";
      }
    } else {
      vuSourceText.textContent = "MUTED / STANDBY";
    }

    const q = state.queue || [];
    upNextBadge.className = "up-next-badge";
    if (btnRetryUpNext) btnRetryUpNext.style.display = "none";
    if (q.length > 0) {
      const next = q[0];
      upNextText.textContent = `${next.title} — ${next.artist || ""}`;
      if (next.buffer_status === "ready") {
        upNextBadge.classList.add("ready");
        upNextBadge.innerHTML = "&#9889; READY";
      } else if (next.buffer_status === "buffering") {
        upNextBadge.classList.add("buffering");
        upNextBadge.innerHTML = "&#9203; BUFFERING";
      } else if (next.buffer_status === "retrying") {
        upNextBadge.classList.add("retrying");
        const rc = next.retry_count || 1;
        const mr = next.max_retries || 3;
        const sec = next.retry_in_sec ? ` · ${next.retry_in_sec}s` : "";
        upNextBadge.innerHTML = `&#128260; RETRYING (${rc}/${mr}${sec})`;
      } else if (next.buffer_status === "failed") {
        upNextBadge.classList.add("failed");
        upNextBadge.innerHTML = "&#9888; FAILED";
        if (btnRetryUpNext) btnRetryUpNext.style.display = "inline-block";
      }
    } else {
      upNextText.textContent = "Queue is empty";
    }

    updateCoverArt(state);
  }

  async function pollState() {
    try {
      const res = await fetch("/api/state?_=" + Date.now(), { cache: "no-store" });
      if (!res.ok) return;
      const state = await res.json();
      lastState = state;
      lastPollPerf = performance.now();

      if (state.current_track && state.stream_mode === "WAV" && state.status === "playing") {
        if (vuFetchedVersion !== state.track_version_id) {
          fetchVuEnvelope(state.track_version_id);
        }
      } else if (!state.current_track || state.stream_mode !== "WAV") {
        vuFetchedVersion = -1;
      }

      // Fetch Suggested Next ONCE per track (never re-hit on 1.5s polling!)
      if (state.current_track) {
        const nextSugKey = `${state.track_version_id}:${state.current_track.source}:${state.youtube_video_id || state.current_track.target || ""}`;
        if (nextSugKey !== suggestedFetchedKey) {
          fetchSuggestedOnce(nextSugKey);
        }
      } else if (suggestedFetchedKey !== "standby") {
        suggestedFetchedKey = "standby";
        renderSuggestedStrip([], "standby");
      }

      renderTelemetry(state);
    } catch (e) {
      const pillDock = document.getElementById("pillDock");
      pillDock.className = "hw-pill offline";
      pillDock.innerHTML = "&#9679; SERVER OFFLINE";
    }
  }

  // 60 FPS Ballistic VU Meter, VFD Spectrum & Floating Notes Loop
  function animate(nowPerf) {
    const dtSec = Math.min(0.05, Math.max(0.001, (nowPerf - lastFramePerf) / 1000));
    lastFramePerf = nowPerf;
    let targetL = 0;
    let targetR = 0;
    let curTime = 0;
    let dur = 0;
    const isPlaying = !!(lastState && lastState.current_track && lastState.status === "playing");

    if (lastState && lastState.current_track) {
      dur = lastState.duration || 0;
      const basePos = lastState.current_time || 0;
      if (isPlaying) {
        const dt = (nowPerf - lastPollPerf) / 1000;
        curTime = basePos + Math.max(0, Math.min(dt, 3.0));
        if (dur > 0) curTime = Math.min(curTime, dur);

        if (lastState.stream_mode === "WAV" && vuData.ready && vuData.track_version_id === lastState.track_version_id && vuData.left.length > 0) {
          const idxF = curTime * (vuData.hz || 10);
          const i0 = Math.max(0, Math.min(vuData.left.length - 1, Math.floor(idxF)));
          const i1 = Math.min(vuData.left.length - 1, i0 + 1);
          const frac = idxF - Math.floor(idxF);
          targetL = vuData.left[i0] + (vuData.left[i1] - vuData.left[i0]) * frac;
          targetR = vuData.right[i0] + (vuData.right[i1] - vuData.right[i0]) * frac;
        } else if (lastState.stream_mode === "HLS-AAC") {
          // Gentle Analog Simulation for HLS-AAC (>600MB / Live Radio)
          const t = nowPerf * 0.001;
          const base = 46 + 13 * Math.sin(t * 2.1) + 8 * Math.sin(t * 5.3) + 5 * Math.cos(t * 8.7);
          const stereo = 5.0 * Math.sin(t * 3.4 + 0.9);
          targetL = Math.max(10, Math.min(86, base + stereo));
          targetR = Math.max(10, Math.min(86, base - stereo * 0.85 + 3 * Math.cos(t * 4.2)));
        }
      } else {
        curTime = basePos;
      }
    }

    // Authentic VU meter ballistics: quick attack, smooth damped decay
    dispL += (targetL - dispL) * (targetL > dispL ? 0.28 : 0.085);
    dispR += (targetR - dispR) * (targetR > dispR ? 0.28 : 0.085);
    if (dispL < 0.15) dispL = 0;
    if (dispR < 0.15) dispR = 0;

    if (vizMode === "vu") {
      const degL = MIN_DEG + (dispL / 100) * (MAX_DEG - MIN_DEG);
      const degR = MIN_DEG + (dispR / 100) * (MAX_DEG - MIN_DEG);
      const dbL = -20 + (dispL / 100) * 23;
      const dbR = -20 + (dispR / 100) * 23;

      needleL.setAttribute("transform", `rotate(${degL.toFixed(2)} ${PIVOT_X} ${PIVOT_Y})`);
      shadowL.setAttribute("transform", `rotate(${degL.toFixed(2)} ${PIVOT_X} ${PIVOT_Y})`);
      needleR.setAttribute("transform", `rotate(${degR.toFixed(2)} ${PIVOT_X} ${PIVOT_Y})`);
      shadowR.setAttribute("transform", `rotate(${degR.toFixed(2)} ${PIVOT_X} ${PIVOT_Y})`);

      dbReadoutL.textContent = dispL < 1 ? "-∞ dB" : `${dbL >= 0 ? "+" : ""}${dbL.toFixed(1)} dB`;
      dbReadoutR.textContent = dispR < 1 ? "-∞ dB" : `${dbR >= 0 ? "+" : ""}${dbR.toFixed(1)} dB`;

      if (dbL > 0) peakHoldL = nowPerf + 140;
      if (dbR > 0) peakHoldR = nowPerf + 140;
      peakLedL.classList.toggle("hot", nowPerf < peakHoldL);
      peakLedR.classList.toggle("hot", nowPerf < peakHoldR);
    } else if (vizMode === "vfd") {
      renderVfdSpectrum(nowPerf, dtSec, isPlaying, curTime, (dispL + dispR) * 0.5);
    } else if (vizMode === "notes") {
      renderFloatingNotes(nowPerf, dtSec, isPlaying, (dispL + dispR) * 0.5);
    }

    // Smooth timeline readout (locked during user drag / post-seek window)
    if (!isDisplayDragging && nowPerf >= displaySeekLockUntil) {
      document.getElementById("timeCur").textContent = formatTime(curTime);
      document.getElementById("timeDur").textContent = dur > 0 ? formatTime(dur) : "--:--";
      const pct = dur > 0 ? Math.min(100, Math.max(0, (curTime / dur) * 100)) : 0;
      document.getElementById("progressFill").style.width = `${pct.toFixed(2)}%`;
      const dispSlider = document.getElementById("displaySeekSlider");
      if (dispSlider && !dispSlider.disabled) {
        dispSlider.value = String(curTime);
      }
    } else if (!isDisplayDragging && nowPerf < displaySeekLockUntil) {
      document.getElementById("timeCur").textContent = formatTime(displayPendingSeekPos);
      const pct = dur > 0 ? Math.min(100, Math.max(0, (displayPendingSeekPos / dur) * 100)) : 0;
      document.getElementById("progressFill").style.width = `${pct.toFixed(2)}%`;
    }

    requestAnimationFrame(animate);
  }

  // Fullscreen + Wake Lock (cleanly docked in Header Flexbox — never overlaps status pills)
  let wakeLock = null;

  async function requestWakeLock() {
    if (!("wakeLock" in navigator)) return;
    try {
      wakeLock = await navigator.wakeLock.request("screen");
    } catch (e) {
      // Browser declined or unsupported context
    }
  }

  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible" && document.fullscreenElement) {
      requestWakeLock();
    }
  });

  window.toggleFullscreen = async function () {
    try {
      if (!document.fullscreenElement && !document.webkitFullscreenElement) {
        const el = document.documentElement;
        if (el.requestFullscreen) await el.requestFullscreen();
        else if (el.webkitRequestFullscreen) el.webkitRequestFullscreen();
        await requestWakeLock();
        showHud("FULLSCREEN ON");
      } else {
        if (document.exitFullscreen) await document.exitFullscreen();
        else if (document.webkitExitFullscreen) document.webkitExitFullscreen();
        showHud("FULLSCREEN OFF");
      }
    } catch (e) {
      showHud("FULLSCREEN UNAVAILABLE");
    }
  };

  window.sendDisplayCmd = async function (payloadOrAction, label) {
    const bodyObj = typeof payloadOrAction === "string" ? { action: payloadOrAction } : payloadOrAction;
    try {
      const res = await fetch("/api/command", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(bodyObj)
      });
      if (res.ok) {
        lastState = await res.json();
        lastPollPerf = performance.now();
        renderTelemetry(lastState);
        showHud(label);
      }
    } catch (e) {
      showHud("SERVER OFFLINE");
    }
  };
  const sendDisplayCmd = window.sendDisplayCmd;

  window.retryCurrentTrack = function () {
    sendDisplayCmd({ action: "toggle_play" }, "RETRYING TRACK...");
  };

  window.retryUpNextTrack = function () {
    sendDisplayCmd({ action: "retry_queue", index: 0 }, "RETRYING UP NEXT...");
  };

  window.toggleRepeatFromDisplay = async function () {
    const nextLabel = (lastState && lastState.repeat_one) ? "REPEAT 1: OFF" : "REPEAT 1: ON";
    await sendDisplayCmd({ action: "toggle_repeat_one" }, nextLabel);
  };

  window.saveCurrentFromDisplay = async function () {
    const btn = document.getElementById("btnDispSave");
    if (!btn || btn.disabled) return;
    btn.disabled = true;
    showHud("SAVING WAV...");
    try {
      const res = await fetch("/api/save_current", { method: "POST" });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showHud(data.detail || "SAVE FAILED");
        btn.disabled = false;
        return;
      }
      if (lastState) savedDispVersionId = lastState.track_version_id;
      btn.classList.add("saved");
      btn.innerHTML = ICON_SAVED_SVG;
      showHud(data.already_exists ? "ALREADY SAVED IN LIBRARY" : "SAVED TO MUSIC LIBRARY");
    } catch (e) {
      showHud("SERVER OFFLINE");
      btn.disabled = false;
    }
  };

  let isDispCastVolDragging = false;
  (function initDispCastVol() {
    const sl = document.getElementById("dispCastVolSlider");
    const pct = document.getElementById("dispCastVolPct");
    if (!sl) return;
    sl.addEventListener("input", () => {
      isDispCastVolDragging = true;
      if (pct) pct.textContent = `${sl.value}%`;
    });
    sl.addEventListener("change", async () => {
      isDispCastVolDragging = false;
      const level = Math.max(0, Math.min(1, parseFloat(sl.value) / 100));
      try {
        await fetch("/api/cast/volume", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ level })
        });
        showHud(`CAST VOL ${sl.value}%`);
      } catch (e) {
        showHud("VOLUME FAILED");
      }
    });
  })();

  let dispCastScanTimer = null;
  let dispWaitingScanFinish = false;

  async function refreshDisplayCastList() {
    const list = document.getElementById("dispCastList");
    const scanBtn = document.getElementById("btnDispCastScan");
    if (!list) return;
    clearTimeout(dispCastScanTimer);
    try {
      const res = await fetch("/api/cast/devices?_=" + Date.now(), { cache: "no-store" });
      if (!res.ok) return;
      const data = await res.json();
      const webOn = data.web_enabled !== false;
      if (scanBtn) {
        scanBtn.disabled = !!data.scanning;
        scanBtn.innerHTML = data.scanning ? "SCAN..." : "&#8635; SCAN";
      }
      list.innerHTML = "";
      const webItem = document.createElement("button");
      webItem.type = "button";
      webItem.className = "disp-cast-item" + (webOn ? " active" : "");
      webItem.innerHTML = `<div style="display:flex;align-items:center;gap:8px;"><span class="disp-cast-check">&#10003;</span><div><div>&#128266; Web Player (30-Pin Dock)</div><div class="disp-cast-sub">iPhone 4s / Safari /player</div></div></div>`;
      webItem.onclick = () => toggleDisplayOutput("web", !webOn, "Web Dock");
      list.appendChild(webItem);

      const devs = data.devices || [];
      if (!devs.length) {
        const msg = document.createElement("div");
        msg.className = "disp-cast-sub";
        msg.style.padding = "8px 4px";
        msg.textContent = data.scanning ? "Scanning LAN for Google Cast..." : "No Cast speakers found. Click SCAN.";
        list.appendChild(msg);
      } else {
        devs.forEach((d) => {
          const isOn = !!d.enabled;
          const wrap = document.createElement("div");
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "disp-cast-item" + (isOn ? " active" : "");
          if (isOn) btn.style.borderRadius = "8px 8px 0 0";
          btn.innerHTML = `<div style="display:flex;align-items:center;gap:8px;"><span class="disp-cast-check">&#10003;</span><div><div>&#128225; ${escapeDisplayHtml(d.name)}</div><div class="disp-cast-sub">${escapeDisplayHtml(d.model_name)} &middot; ${escapeDisplayHtml(d.host)}</div></div></div>`;
          btn.onclick = () => toggleDisplayOutput(d.uuid, !isOn, d.name);
          wrap.appendChild(btn);

          if (isOn) {
            const vBox = document.createElement("div");
            vBox.className = "disp-cast-vol-inline";
            const pct = Math.round((typeof d.volume === "number" ? d.volume : 0.5) * 100);
            vBox.innerHTML = `<span>VOL</span><input type="range" min="0" max="100" step="1" value="${pct}"><span style="min-width:28px;text-align:right;">${pct}%</span>`;
            const sl = vBox.querySelector("input");
            const lbl = vBox.querySelectorAll("span")[1];
            sl.oninput = () => { lbl.textContent = `${sl.value}%`; };
            sl.onchange = async () => {
              try {
                await fetch("/api/cast/volume", {
                  method: "POST",
                  headers: { "Content-Type": "application/json" },
                  body: JSON.stringify({ target: d.uuid, level: Math.max(0, Math.min(1, parseFloat(sl.value) / 100)) })
                });
                showHud(`${d.name.slice(0, 14).toUpperCase()} VOL ${sl.value}%`);
              } catch (err) {
                showHud("VOLUME FAILED");
              }
            };
            wrap.appendChild(vBox);
          }
          list.appendChild(wrap);
        });
      }

      const tip = document.createElement("div");
      tip.className = "disp-cast-sub";
      tip.style.padding = "4px 2px 0";
      tip.textContent = "Tick multiple speakers for multi-zone Wi-Fi broadcast.";
      list.appendChild(tip);

      const foot = document.createElement("div");
      foot.className = "disp-cast-sub";
      foot.style.textAlign = "right";
      foot.style.padding = "2px 2px 0";
      if (data.scanning) {
        foot.textContent = "Scanning LAN (~3.5s)...";
        dispCastScanTimer = setTimeout(refreshDisplayCastList, 800);
      } else {
        const tStr = data.last_scan_at ? new Date(data.last_scan_at).toLocaleTimeString() : "";
        foot.textContent = `Active: ${data.output_summary || "Web Dock"} · ${devs.length} Cast${tStr ? " · " + tStr : ""}`;
        if (dispWaitingScanFinish) {
          dispWaitingScanFinish = false;
          showHud(devs.length ? `FOUND ${devs.length}: ${devs[0].name.toUpperCase()}` : "NO CAST SPEAKERS FOUND");
        }
      }
      list.appendChild(foot);
    } catch (e) {
      list.innerHTML = '<div class="disp-cast-sub">Unable to load Cast devices.</div>';
    }
  }

  async function toggleDisplayOutput(target, enabled, label) {
    showHud(enabled ? `ENABLING ${(label || "OUTPUT").toUpperCase()}...` : `DISABLING ${(label || "OUTPUT").toUpperCase()}...`);
    try {
      const res = await fetch("/api/cast/toggle", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ target, enabled })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showHud(data.detail || "OUTPUT TOGGLE FAILED");
        return;
      }
      if (data.state) {
        lastState = data.state;
        lastPollPerf = performance.now();
        renderTelemetry(lastState);
      }
      refreshDisplayCastList();
      showHud(`OUTPUT: ${(data.output_summary || "UPDATED").toUpperCase()}`);
    } catch (e) {
      showHud("SERVER OFFLINE");
    }
  }

  window.toggleDisplayCastMenu = function () {
    const pop = document.getElementById("dispCastPopover");
    if (!pop) return;
    const willOpen = !pop.classList.contains("open");
    pop.classList.toggle("open", willOpen);
    if (willOpen) refreshDisplayCastList();
    else clearTimeout(dispCastScanTimer);
  };

  window.closeDisplayCastMenu = function () {
    clearTimeout(dispCastScanTimer);
    dispWaitingScanFinish = false;
    const pop = document.getElementById("dispCastPopover");
    if (pop) pop.classList.remove("open");
  };

  window.scanDisplayCast = async function () {
    dispWaitingScanFinish = true;
    try {
      await fetch("/api/cast/scan", { method: "POST" });
      showHud("SCANNING CAST SPEAKERS...");
      refreshDisplayCastList();
    } catch (e) {
      dispWaitingScanFinish = false;
      showHud("SCAN FAILED");
    }
  };

  async function selectDisplayOutput(target) {
    showHud(target === "web" ? "SWITCHING TO DOCK..." : "CONNECTING CAST...");
    try {
      const res = await fetch("/api/cast/select", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ target })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showHud(data.detail || "CAST CONNECT FAILED");
        return;
      }
      if (data.state) {
        lastState = data.state;
        lastPollPerf = performance.now();
        renderTelemetry(lastState);
      }
      closeDisplayCastMenu();
      showHud(target === "web" ? "OUTPUT: WEB DOCK" : `CAST: ${(data.active_name || "SPEAKER").toUpperCase()}`);
    } catch (e) {
      showHud("SERVER OFFLINE");
    }
  }

  window.submitQuickAdd = async function (event) {
    if (event) event.preventDefault();
    const input = document.getElementById("quickAddInput");
    const btn = document.getElementById("btnQuickAdd");
    const query = input ? input.value.trim() : "";
    if (!query || !btn || btn.disabled) return;

    btn.disabled = true;
    btn.textContent = "กำลังหา...";
    try {
      const res = await fetch("/api/display/quick_add", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showHud(data.detail || "ไม่พบเพลง");
        return;
      }
      if (data.state) {
        lastState = data.state;
        lastPollPerf = performance.now();
        renderTelemetry(lastState);
      }
      const srcLabel = data.matched_source === "local" ? "LOCAL" : "YT";
      const titleShort = ((data.track && data.track.title) || query).slice(0, 30);
      if (data.action_taken === "playing_now") {
        showHud(`\u25B6 PLAYING (${srcLabel}): ${titleShort}`);
      } else {
        showHud(`\u26A1 UP NEXT (${srcLabel}): ${titleShort}`);
      }
      if (input) {
        input.value = "";
        input.blur();
      }
    } catch (err) {
      showHud("SERVER OFFLINE");
    } finally {
      btn.disabled = false;
      btn.innerHTML = "&#9889; ลัดคิว";
    }
  };

  // Host Laptop Keyboard Shortcuts: V = Visuals, F = Fullscreen, R = Retry, Space = Play/Pause, ArrowRight = Next
  window.addEventListener("keydown", (ev) => {
    if (ev.target && (ev.target.tagName === "INPUT" || ev.target.tagName === "TEXTAREA")) return;
    if (ev.key === "v" || ev.key === "V") {
      ev.preventDefault();
      window.cycleVizMode();
    } else if (ev.key === "f" || ev.key === "F") {
      ev.preventDefault();
      window.toggleFullscreen();
    } else if (ev.key === "r" || ev.key === "R") {
      if (lastState && lastState.status === "error") {
        ev.preventDefault();
        window.retryCurrentTrack();
      } else if (lastState && lastState.queue && lastState.queue[0] && lastState.queue[0].buffer_status === "failed") {
        ev.preventDefault();
        window.retryUpNextTrack();
      }
    } else if (ev.code === "Space") {
      ev.preventDefault();
      sendDisplayCmd("toggle_play", "PLAY / PAUSE");
    } else if (ev.key === "ArrowRight") {
      ev.preventDefault();
      sendDisplayCmd("skip", "NEXT TRACK");
    }
  });

  applyVizMode(vizMode, false);
  setInterval(pollState, 1500);
  pollState();
  requestAnimationFrame(animate);
})();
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


@app.get("/display", response_class=HTMLResponse)
async def display_page() -> HTMLResponse:
    return HTMLResponse(content=DISPLAY_HTML, headers=NO_CACHE_HEADERS)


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
    print(f"  Display URL (TV / Tablet Deck)    : http://{lan_ip}:{PORT}/display")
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


def _maybe_auto_open_display() -> None:
    """Open http://127.0.0.1:<PORT>/display in default browser if --open-display or AUTO_OPEN_DISPLAY=1."""
    cli_flag = "--open-display" in sys.argv[1:]
    env_flag = os.environ.get("AUTO_OPEN_DISPLAY", "0").strip().lower() in ("1", "true", "yes", "on")
    if not (cli_flag or env_flag):
        return

    url = f"http://127.0.0.1:{PORT}/display"

    def _open_later() -> None:
        time.sleep(1.4)
        try:
            logger.info("Opening Analog Hi-Fi Display in browser: %s", url)
            webbrowser.open(url)
        except OSError as exc:
            logger.warning("Could not auto-open browser for %s: %s", url, exc)

    threading.Thread(target=_open_later, daemon=True).start()


if __name__ == "__main__":
    _install_shutdown_cleanup_hooks()
    run_preflight_checks()
    _maybe_auto_open_display()
    uvicorn.run(app, host=HOST, port=PORT, log_level="info")
