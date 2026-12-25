# Changelog

All notable changes to **30-Pin Wi-Fi Dock Streamer (Legacy iOS Audio Bridge)** are documented in this file.

## [1.6.0] — 2026-12-26 — Multi-Zone Google Cast Broadcasting, Per-Zone Volume & Display Transport Polish

### Added
- **Multi-Zone Wi-Fi Broadcasting (`CastManager` with Optional `pychromecast`):**
  - Supports ticking any combination of **Web Player (30-Pin Dock)** + **1 or more Google Cast speakers** (e.g., Audio Pro C5 MKII, Google Home Speaker Groups, Nest Audio) simultaneously via checkbox UI on both `/remote` and `/display`.
  - Uses modern non-deprecated `pychromecast` v14 `CastBrowser` + `Zeroconf` in a non-blocking background thread (`3.5s` auto-discovery on startup & manual `↻ Scan` with live 800ms UI polling) and direct TCP connection via `get_chromecast_from_host` (~0.25s connect time).
  - Graceful optional import (`pychromecast>=14.0.0` added to `requirements.txt`): runs normally in Web Dock mode even if `pychromecast` is not installed.
  - **Cast API Endpoints:**
    - `GET /api/cast/devices` — Lists discovered Cast speakers, `web_enabled`, per-speaker `enabled`/`volume`, `output_summary`, and `last_scan_at`.
    - `POST /api/cast/scan` — Triggers non-blocking LAN mDNS scan.
    - `POST /api/cast/toggle` — Independently enables/disables `"web"` or any `"<cast_uuid>"` (joining live playback mid-track when ticked ON).
    - `POST /api/cast/select` — Legacy exclusive-output switcher.
    - `POST /api/cast/volume` — Controls individual Cast speaker volume (`target: uuid`) or Master Cast volume across all active Cast outputs.
  - **Parallel Fan-Out & Live Display Sync:** Broadcasts direct LAN WAV (`audio/wav`) or HLS (`application/x-mpegURL`) URLs + track metadata/thumbnails in parallel to all ticked speakers, forwards `Play/Pause`, `Next`, `Stop`, and `Seek`, syncs `current_time` so `/display` VU/VFD meters stay locked to Cast playback, and auto-advances queues on `IDLE / FINISHED`.
- **Save (`↓`) & Repeat (`↻`) Symbol Buttons on `/display`:**
  - Added inline **One-Tap Save (`↓` → emerald `✓`)** and **Repeat Track (`↻`)** icon buttons alongside `▶/❚❚` and `⏭` right beside the interactive amber Seek Bar on `/display`.

### Verified Invariants
- `/player` (`PLAYER_HTML`, Strict ES5 + Legacy CSS, `silence.wav` keep-alive, HTTP 206 & HLS router) remained **100% byte-for-byte untouched** — when Web Player is unticked, `/api/state` transparently parks `/player` in silent keep-alive without modifying a single byte of `/player`.

---

## [1.5.0] — 2026-12-25 — Vintage Analog Hi-Fi Deck Display (`/display`), 3-Mode Visualizers, Quick Add & 3-Mode Volume Normalization

### Added
- **Vintage Analog Hi-Fi Deck Display (`GET /display` — Zero Audio Streaming):**
  - Brushed dark-aluminum & champagne-gold '80s–'90s stereo monitor designed for Tablets, Smart TVs, and Host Laptops (never pulls `/stream/*` audio — playback stays 100% on `/player`).
  - **Real Stereo L/R RMS VU Meters (`GET /api/display/vu`):** Pure Python stdlib (`wave`, `array('h')`, `math` — zero `audioop`, Python 3.12/3.13+ safe) computing 10 Hz stereo L/R RMS envelopes in a non-blocking daemon thread with `-4 dB` soft-knee calibration, 60fps analog ballistics, and red `PEAK` LEDs (`> 0 dB`). Falls back to Gentle Analog Simulation in `HLS-AAC` mode.
  - **3-Mode Visualization Switcher (`V` key + Header Pill + `localStorage`):**
    1. **Analog VU Meters** (dual warm-amber curved scales `-20..+3 dB` + `PEAK` LEDs)
    2. **VFD Spectrum Analyzer** ('90s 18-bar segmented VFD driven by an 8-band 64-sample Goertzel analyzer + 0.5s gravity Peak Hold)
    3. **Floating Notes & Warm Particles** (ambient golden bokeh & musical notes reactive to Stereo RMS)
  - **Zero-Disk Artwork Resolver (`GET /api/display/cover`):** Loads YouTube thumbnails directly (`maxresdefault.jpg` → `hqdefault.jpg`), resolves sibling folder covers (`cover.jpg`/`folder.jpg`/`cover.png`) or in-memory `ffmpeg image2pipe` embedded art (RAM-cached for 1 track), and falls back to a Pure SVG slowly rotating vinyl disc.
  - **Quick Add / Play Next Bar (`POST /api/display/quick_add`):** Search bar right above the visualizer that checks Local Lossless first (`.flac > .wav > .m4a > .opus > .mp3`), falls back to YouTube Innertube #1 result, and plays immediately if idle or cuts to `queue[0]` (`UP NEXT`) if playing.
  - **Compact "Suggested Next" Strip (`GET /api/display/suggested`):** Fetches related tracks once per track via YouTube Innertube `/youtubei/v1/next` (RAM-cached up to 30 `video_id`s, zero API keys / zero `yt-dlp`) or samples 4 unqueued local tracks, with one-tap `+` → `✓ QUEUED` cards.
  - **Interactive Seek Bar, Symbol Controls & Contextual Retry:** Scrubbable amber seek bar (WAV mode), inline `▶/❚❚` & `⏭` symbol buttons, and contextual `↻ RETRY CONNECTION` / `↻ RETRY` buttons (plus `R` shortcut) whenever an HLS/WAV track or Up Next queue item fails.
  - **Host Laptop Convenience:** Added `--open-display` CLI flag / `AUTO_OPEN_DISPLAY=1` env var, Wake Lock + Fullscreen (`F`), keyboard shortcuts (`V`, `F`, `R`, `Space`, `→`), and `Display URL (TV / Tablet Deck)` startup printout.
- **3-Mode Coupled-Stereo Volume Normalization (`OFF` → `YT ONLY` → `ALL`):**
  - Uses fast coupled-stereo `ffmpeg` `dynaudnorm=f=500:g=31:p=0.89:m=10:c=1:b=1` (preserving stereo imaging, ~4× faster than 192 kHz `loudnorm`).
  - Defaults to `YT ONLY` (`NORMALIZE_MODE=yt_only`): normalizes YouTube & YouTube-cached tracks while keeping true Local Lossless (`.flac`/`.wav`) 100% Bit-Perfect.
  - Added `🔊 Norm: YT / ALL / OFF` toggle on `/remote` (`action: "cycle_normalize"`) and `NORM -14 LUFS` / `BIT-PERFECT` hardware LED badge on `/display`.

### Verified Invariants
- `/player` (`PLAYER_HTML`, Strict ES5 + Legacy CSS, `silence.wav` keep-alive, HTTP 206 & HLS router) remained **100% byte-for-byte untouched**.

---

## [1.4.1] — 2026-12-24 — Native `.opus` Library Support & Automatic Local Cache Lookup

### Added
- **Native `.opus` Support in Local Library:** Added `.opus` to `SUPPORTED_AUDIO_EXTENSIONS` (`.flac`, `.wav`, `.m4a`, `.opus`, `.mp3`), allowing existing local Opus caches and collections to appear in `/remote` and stream bit-perfect 16-bit/44.1kHz WAV (or HLS for >56 min) to the 30-pin dock.
- **Automatic Local Cache Lookup Before YouTube (`find_local_cached_audio`):**
  - Before invoking `yt-dlp` for a YouTube track (from **DJ Lumei** or **YouTube Search**), the server checks `MUSIC_LIBRARY_DIR` for an already-cached local match using high-precision normalized matching (exact stem match or strict >=70% token-overlap match) with quality preference (`.flac > .wav > .m4a > .opus > .mp3`).
  - On a cache hit, the track seamlessly plays from disk with **0 YouTube requests**, bypassing YouTube pacing delays and bot-check exposure, and surfaces `LOCAL CACHE (<FMT>)` + a toast indicator on `/remote`.
  - Configurable via `ENABLE_LOCAL_CACHE_LOOKUP` (default `1`).

---

## [1.4.0] — 2026-12-24 — Smart Queue Pacing, Bot-Check Backoff & Retry Visibility

### Added
- **Smart YouTube Pre-Buffer Pacing Scheduler:**
  - Introduces configurable background pacing (`PREBUFFER_YOUTUBE_DELAY_SEC`, default `10.0s` + `0–2.5s` jitter) between consecutive YouTube pre-buffers and lowers default pre-buffer depth to **`MAX_PREBUFFER_TRACKS = 3`** (env-configurable) to prevent bursting back-to-back YouTube requests and triggering bot checks.
  - Local library tracks and immediate active playback (`Play Now` / `Next`) bypass background pacing so responsiveness remains instant.
  - Replaces blocking `time.sleep()` waits with an interruptible `threading.Event` wakeup so `Stop`, `Next`, queue edits, and shutdown respond immediately.
- **Resilient Bot-Check Backoff & Global Cooldown:**
  - Classifies `yt-dlp` errors (`bot_check` / `429` vs `network` / `transient` vs `unavailable`).
  - Applies exponential backoff with jitter (`30s → 90s → 180s` for bot-check/rate-limits; `5s → 15s → 30s` for transient glitches) up to `PREBUFFER_MAX_RETRIES` (default `3`), plus a temporary global YouTube background cooldown so subsequent queued YouTube tracks do not hammer YouTube during a rate-limit window.
  - Prevents active playback from immediately double-hammering YouTube on a bot-check error and surfaces a clear rate-limit message in `last_error`.
- **Queue Retry Visibility & Manual `↻ Retry` on `/remote`:**
  - Exposes `"retrying"` and `"failed"` in `buffer_status` (along with `retry_count`, `max_retries`, `retry_in_sec`, and `buffer_error`) instead of masking failed tracks as `"queued"`.
  - Adds **`🔄 Retrying (1/3 · 24s)`** and **`⚠ Failed`** pills, concise error hints, header counts (`Ready · Retrying · Failed`), and a one-tap **`↻ Retry`** button (`POST /api/command` with `action: "retry_queue"`) on queue cards.

### Fixed
- **Silent Queue Failures on YouTube Bot-Check:** Tracks failing background pre-buffer no longer appear permanently stuck on `queued`; they gracefully enter timed backoff with visible countdowns and clear final status if retries are exhausted.

---

## [1.3.1] — 2026-12-24 — Fix HLS Long-Stream Freeze (Windows 4KB `stderr` Pipe Deadlock)

### Fixed
- **HLS Mid-Stream Freeze (~8 min mark on Windows):** Eliminated `stderr=subprocess.PIPE` in `HlsStreamJob` for both `yt-dlp` and `ffmpeg`. Previously, undrained `yt-dlp` progress lines filled the 4 KB Windows pipe buffer after ~60 seconds of downloading (~123 segments / ~8:12 of audio), blocking `yt-dlp` and starving `ffmpeg`. `HlsStreamJob` now writes `stderr` to session-scoped log files (`yt_stderr.log`, `ff_stderr.log`) inside the temporary HLS folder (auto-closed and deleted on session close) and passes `--no-progress` to `yt-dlp`.
- **Atomic HLS Playlist Updates:** Added `-hls_flags temp_file` (`delete_segments+temp_file` for live streams) so `ffmpeg` writes `index.m3u8.tmp` and atomically replaces `index.m3u8`, preventing iOS 7 Safari from ever reading a half-written playlist.

### Improved
- **Long-Mix & 24/7 Live Resilience:** Increased `yt-dlp` HLS flags to `--retries 10`, `--fragment-retries 10`, and `--socket-timeout 20`.

---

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
