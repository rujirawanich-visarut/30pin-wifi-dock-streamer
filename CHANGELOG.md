# Changelog

All notable changes to **30-Pin Wi-Fi Dock Streamer (Legacy iOS Audio Bridge)** are documented in this file.

## [1.3.0] — 2026-12-23 — Rolling Queue Pre-Buffering, In-Flight Handoff & Zero-Leak Temp Cleanup

### Added
- **Rolling Multi-Track Queue Pre-Buffering:** Sequentially pre-renders up to **5 upcoming WAV tracks** (`MAX_PREBUFFER_TRACKS = 5`) in the background under a **1.5 GB** total temp cap (`MAX_PREBUFFER_BYTES`), enabling instant **0-second promotion** across consecutive `Next` skips (Track 1 → Track 2 → Track 3 → ...).
- **In-Flight Handoff (Zero Redundant Downloads):** Pressing `Next` onto a track currently being pre-buffered now smoothly adopts the in-flight background download/render instead of killing and restarting `yt-dlp`, eliminating back-to-back YouTube decode glitches.
- **Per-Track Queue Buffer Badges on `/remote`:** Every queued track now displays its live buffer status (`⚡ Ready`, `⏳ Buffering...`, or `📻 HLS Stream`) along with a ready count summary in the queue header (`Up Next Queue (3 · 2 Ready)`).
- **Zero-Leak Temp Auto-Cleanup (Always Clean to `silence.wav` Only):**
  - **Exit & Windows Console-Close Hooks:** Registers `atexit` and Windows `SetConsoleCtrlHandler` (`CTRL_CLOSE_EVENT`, `CTRL_C_EVENT`, `CTRL_SHUTDOWN_EVENT`) so closing the terminal window immediately clears the queue and wipes all temp WAV/raw/HLS files leaving only `silence.wav`.
  - **All-Clients-Offline Auto-Sweep (`180s`):** If neither `/player` nor `/remote` polls for 3 consecutive minutes, the server watchdog automatically clears the queue and purges temp cache down to `silence.wav` only.
  - **Startup & Stop Purge:** Guarantees a clean temp directory containing only `silence.wav` on every startup and `Stop` command.
- **Transparent 1× YouTube Auto-Retry:** Automatically retries transient `yt-dlp` / `ffmpeg` decode errors once before surfacing `DECODE ERROR`.

### Fixed
- **Mid-Flight Temp Deletion Race Condition:** Hardened `_cleanup_old_wav_files()` to explicitly protect active jobs' `raw_*` prefixes, `.part.wav` staging files, `output_path`, and `silence.wav` so background cleanups can never delete an active render's working files mid-conversion.

---

## [1.2.0] — 2026-12-23 — iOS 7.1.2 Keep-Alive, Bulletproof ES5 Polling & Dock Connection Telemetry

### Added
- **iOS 7.1.2 Audio Keep-Alive During `buffering` & Armed `idle`:** Upgraded `/stream/silence.wav` to a lightweight 2-second 16-bit/44.1kHz stereo silent WAV (`352 KB`) looped during `buffering` and armed `idle` states (`startSilenceKeepAlive()`). Prevents iOS 7.1.2 Safari from suspending WebKit/JS timers during long (10s+) WAV renders or track switches when the screen dims/locks.
- **Live iPhone 4s Dock Telemetry (`player_online` & `player_armed`):**
  - `/player` sends `&client=player&armed=1|0` on every `/api/state` heartbeat.
  - `/remote` displays a real-time Dock link pill (`● iPhone 4s`, `⚠ Tap Arm`, or `⚠ Dock Offline`) in the header plus an inline warning banner above Now Playing whenever iPhone 4s disconnects or needs `TAP TO ARM DOCK`.
- **Multi-Step Playback Retry & Error Self-Recovery on `/player`:** Releases the prior CoreMedia socket cleanly (`audio.pause()`) before switching `audio.src` (tagged with `&v=<version>`), retries playback at `700ms / 1800ms / 3500ms`, hooks `loadeddata`/`canplay`/`canplaythrough`, and auto-recovers from transient `<audio>` errors up to 2 times (100% Strict ES5).

### Fixed
- **Permanent XHR Polling Deadlock on iOS 7 Safari:** Added `xhr.timeout = 4500`, `ontimeout`/`onerror`/`onabort` handlers, and a `pollStartedAt > 5500ms` stale-lock watchdog that aborts stalled requests so `/player` never freezes silently mid-session.
- **False-Resume on Track Switch:** Prevented `applyState()` from reusing a stale or errored `/stream/current.wav` URL without matching the active `track_version_id`.

---

## [1.1.0] — 2026-12-22 — Apple Native HLS v3 Fallback for >600 MB Tracks & 24/7 Live Streams

### Added
- **Apple Native HLS v3 Engine (`HlsStreamJob`):** Replaced legacy chunked `MP3-320` fallback (rejected by iOS 7.1.2 `AppleCoreMedia` due to missing `HTTP 206` range length) with native Apple HLS v3 (`#EXT-X-VERSION:3`, 4-second **AAC 256kbps** MPEG-TS `.ts` segments):
  - **Long VoD Mixes (`> 600 MB` / `> 56 min`):** Uses `-hls_playlist_type event` so playback begins from `0:00` in ~1–3 seconds with full seeking inside buffered segments.
  - **24/7 Live Streams:** Uses a rolling 8-segment live window (`-hls_list_size 8 -hls_flags delete_segments`) for bounded disk usage.
- **Dedicated HLS Endpoints:** Added `GET /stream/hls/{session_id}/index.m3u8` (`application/vnd.apple.mpegurl`) and `GET /stream/hls/{session_id}/{segment_name}` (`video/MP2T` with path-traversal protection and `HTTP 206` support).
- **Remote & Player HLS Indicators:** Displays `HLS 256k Stream` badge on `/remote` and `HLS` status pill on `/player`, automatically disabling WAV-only Seek Bar and One-Tap Save while streaming HLS.

### Fixed
- **Large Track (>600 MB) Playback Failure on iPhone 4s:** Resolved `AppleCoreMedia` instant disconnect on long YouTube mixes and live radio streams.
