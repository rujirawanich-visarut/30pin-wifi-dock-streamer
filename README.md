# 30-Pin Wi-Fi Dock Streamer (Legacy iOS Audio Bridge)

**Zero-Hardware. Zero-Jailbreak. Bit-Perfect Wi-Fi Streaming for Legendary 30-Pin Audio Docks.**

Turn an old **iPhone 4s (iOS 7.1.2+)** and classic 30-pin speaker docks—such as the **Geneva Sound System Model S**, **Yamaha 30-Pin Docks**, **Bose SoundDock**, or **B&W Zeppelin**—into a modern, lossless Wi-Fi audio streamer controlled wirelessly from your main smartphone via the **Lumei Sound Deck** interface.

---

## Why This Project Exists

Classic 30-pin speaker docks from the 2010s feature remarkable acoustic cabinets and built-in Class-D amplifiers, yet many end up collecting dust due to outdated Bluetooth 2.1 modules or obsolete 30-pin connectors.

Instead of soldering ESP32 boards or jailbreaking legacy iPhones, this single-file Python server (**FastAPI + Uvicorn + FFmpeg + yt-dlp**) offloads all heavy streaming, transcoding, and queue orchestration to your host PC/laptop/Raspberry Pi—turning the docked iPhone 4s into a dedicated, cool-running **Wi-Fi-to-30-Pin Cirrus Logic DAC Bridge**.

---

## Audio Data Pipeline Architecture

```text
+-----------------------------------------------------------------------------+
|                        CONTROL PLANE (Main Smartphone)                      |
|  GET /remote  —  LUMEI SOUND DECK (Responsive Dark UI)                      |
|  [Ask Lumei DJ Console]  [YouTube Search / URL]  [Local Lossless Library]   |
|  [Seek Bar (WAV)]  [Queue Reorder/Shuffle]  [Repeat 1]  [One-Tap Save]      |
+--------------------------------------+--------------------------------------+
                                       | HTTP REST (POST /api/command,
                                       | GET /api/state, /api/recs/*)
                                       v
+-----------------------------------------------------------------------------+
|                 COMPUTE & HYBRID DECODING ENGINE (Host PC)                  |
|                        dock_streamer.py (Port 8080)                         |
|                                                                             |
|  +-------------------------------+     +---------------------------------+  |
|  | Lumei DJ Console              |     | Hybrid Audio Router (600 MB)    |  |
|  | LLM-Compiled Edge Heuristics  |     | est_wav = duration * 176,400 B  |  |
|  | -> YouTube Innertube API      |     +--------+---------------+--------+  |
|  | (Zero LLM API / Zero Cost)    |              |               |           |
|  +-------------------------------+   <= 600 MB  |               | > 600 MB  |
|                                      (<=56 min) |               | or Live   |
|                                                 v               v           |
|                             +-----------------------+   +----------------+  |
|                             | Double-Buffer WAV PCM |   | Live MP3 Pipe  |  |
|                             | 16-bit / 44.1kHz      |   | 320kbps CBR    |  |
|                             | current.wav + next.wav|   | yt-dlp->ffmpeg |  |
|                             | HTTP 206 Range Ready  |   | Zero Disk Temp |  |
|                             +-----------+-----------+   +-------+--------+  |
+-----------------------------------------|-----------------------|-----------+
                                          | /stream/current.wav   | /stream/current.mp3
                                          | (206 Partial Content) | (Chunked audio/mpeg)
                                          v                       v
+-----------------------------------------------------------------------------+
|             HARDWARE BRIDGE & DAC (iPhone 4s — iOS 7.1.2 Safari)            |
|  GET /player  —  100% Strict ES5 JS + Legacy CSS (320x480px OLED Black)     |
|  AppleCoreMedia -> Built-in Cirrus Logic DAC -> 30-Pin Analog Line-Out      |
+--------------------------------------+--------------------------------------+
                                       | 30-Pin Dock Connector (Line-Out)
                                       v
+-----------------------------------------------------------------------------+
|            CLASSIC 30-PIN SPEAKER DOCK (Class-D Amp & Speakers)             |
|       Geneva Model S / Yamaha / Bose SoundDock / B&W Zeppelin / etc.        |
+-----------------------------------------------------------------------------+
```

---

## Lumei DJ Console (Embedded Edge-Heuristic Vibe Engine)

The **Ask Lumei** tab on `/remote` introduces a fast, radio-style music discovery engine built on **LLM-Compiled Edge Heuristics**:

- **Design-Time Intelligence, Zero-Cost Edge Runtime:** Acoustic mood taxonomies, natural-language filler decontamination rules (English & Thai), aesthetic query anchors (e.g., *unplugged*, *acoustic live*, *The First Take* standard), and negative quality filters were distilled with an LLM and compiled directly into deterministic Python heuristics.
- **Zero LLM API Calls & Sub-Second Latency:** Every mood request runs locally with zero API keys, zero token costs, and no cloud AI latency—querying the **YouTube Innertube API** directly in `< 1–2 seconds`.
- **Acoustic Quality Guardrails:** Automatically strips out disruptive genres (`remix`, `bass boost`, `edm`, `club mix`, `hard rock`, `nightcore`) so your 30-pin speaker dock maintains a warm, fatigue-free soundstage.
- **One-Tap Vibe Chips & Random Vibe:** Includes instant chips (`AI Music`, `Vocal Jazz Live`, `BGM Piano`, `The First Take`, `Healing`), a **Random Vibe** cluster rotator, and automatic cluster adaptation based on the currently playing track.

---

## Key Features

- **Pure Audio Path (Offloaded Compute):** Heavy decoding runs via FFmpeg on the host machine. The iPhone 4s stays cool and acts strictly as a low-noise network receiver feeding its Cirrus Logic DAC and 30-pin Line-Out.
- **Hybrid Auto-Fallback Engine (600 MB Threshold):**
  - **Standard Tracks (`<= 600 MB` / `<= 56 min`):** Rendered as uncompressed **16-bit / 44.1kHz Stereo WAV (PCM)** with a finite RIFF header and served via `FileResponse` with full `HTTP 206 Partial Content` and `Accept-Ranges: bytes` support required by iOS 7's `AppleCoreMedia`.
  - **Long Mixes (`> 600 MB` / `> 56 min`) & Live Streams:** Automatically falls back to real-time **Chunked MP3 320kbps CBR** piping (`yt-dlp -> ffmpeg -f mp3 -b:a 320k -fflags nobuffer -flush_packets 1 pipe:1`) with zero disk staging.
- **Double-Buffer Pre-rendering & Triple-Layer Auto-Play:**
  - While Track 1 plays, the server pre-renders Track 2 (`next_<id>.wav`) in the background. When Track 1 ends or Next is pressed, Track 2 promotes in **0 seconds** while Track 3 starts pre-buffering automatically.
  - **Triple-Layer End Detection** overcomes iOS 7 Safari `<audio>` quirks: (1) ES5 `addEventListener("ended")`, (2) 1.5s polling & `timeupdate` duration check, and (3) a pause-aware **Server-Side WAV Duration Watchdog** that keeps queues advancing even if the iPhone 4s screen locks.
- **Interactive Seek Bar (WAV Mode):** Drag-locked (`isDragging` + post-seek snapback guard) timeline scrubber on `/remote` with automatic Watchdog resync and safe `readyState >= 1` + `try/catch` handling on iOS 7. Automatically hides/locks in `MP3-320` live stream mode.
- **Strict Legacy iOS 7.1.2 Compatibility:** `/player` is written in **100% Strict ES5 JavaScript** (`var`, `XMLHttpRequest`, `JSON.parse`) and **Legacy CSS** (`display: table/table-cell`, `px/%`) with zero ES6+ syntax, Flexbox, or CSS Variables.
- **Maintenance-Free Temp Cache & One-Tap Save:**
  - Limits temp staging (`%TEMP%/lumei_dock_wav_cache` or `/tmp/lumei_dock_wav_cache`) to a strict maximum of **2 WAV files** (`current` + `next`) and auto-purges old files on track change, queue edit, stop, or shutdown.
  - Love a YouTube track you're listening to? Tap **`💾 Save`** on `/remote` to copy the rendered 16-bit/44.1kHz WAV straight into your permanent `MUSIC_LIBRARY_DIR` with automatic filename sanitization.
- **Live Server Readiness Indicator:** Displays real-time host status (`Server Ready · yt-dlp + WAV` / `Local Only` / `Offline`) directly in `/remote`.

---

## Quick Start & Configuration

### Prerequisites

- **Python 3.11+**
- **FFmpeg** (and `ffprobe`, installed and available in your system `PATH`)
- **Node.js** *(Recommended for `yt-dlp` 2026+ YouTube extraction via `--js-runtimes node`)*

### 1. Installation

```bash
git clone https://github.com/YOUR_USERNAME/30pin-wifi-dock-streamer.git
cd 30pin-wifi-dock-streamer
pip install -r requirements.txt
```

### 2. Configuration (Optional Environment Variables)

By default, `dock_streamer.py` scans `./music_library` (auto-created on startup) and listens on `0.0.0.0:8080`. Override them via environment variables if desired:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MUSIC_LIBRARY_DIR` | `./music_library` | Directory scanned recursively for `.flac`, `.wav`, `.m4a`, `.mp3` and target for One-Tap Save |
| `PORT` | `8080` | HTTP server port (plain HTTP avoids legacy iOS 7 TLS/SSL errors) |
| `HOST` | `0.0.0.0` | Network interface bind address |

**Linux / macOS:**
```bash
export MUSIC_LIBRARY_DIR="/path/to/your/lossless/music"
export PORT=8080
python3 dock_streamer.py
```

**Windows (PowerShell):**
```powershell
$env:MUSIC_LIBRARY_DIR = "D:\Music"
$env:PORT = "8080"
python -X utf8 dock_streamer.py
```

### 3. Connect Your Devices

The console prints your local LAN URLs on startup (for example, `http://192.168.1.100:8080`):

1. **On the iPhone 4s (Docked on 30-Pin Speaker):**
   - Open Safari and go to `http://<LAN_IP>:8080/player`
   - *(Recommended)* Tap **Share → Add to Home Screen** for a full-screen dedicated dock display, and set **Settings → General → Auto-Lock → Never**.
   - Tap **`TAP TO ARM DOCK`** once to unlock iOS 7 Safari audio playback.
2. **On Your Main Smartphone / Laptop:**
   - Open any modern browser and go to `http://<LAN_IP>:8080/remote`
   - Use **DJ Lumei**, **YouTube**, or **Local Lossless** to stream bit-perfect audio to your dock!

---

## Maintenance & Troubleshooting

- **YouTube playback fails or stops working:** YouTube updates its streaming backend frequently. Update `yt-dlp` and ensure **Node.js** is in your `PATH`:
  ```bash
  pip install -U yt-dlp
  ```
- **Cannot connect from phones on Wi-Fi:** Confirm both phones and the host computer are on the same Wi-Fi network (Private network profile on Windows) and allow inbound **TCP Port 8080** in your OS Firewall.
- **Manual Temp Cache Inspection / Cleanup:** Normally auto-cleaned (max 2 WAV files at a time). After an abrupt power loss, you can safely clear the temp cache folder:
  - **Windows (PowerShell):** `Remove-Item "$env:TEMP\lumei_dock_wav_cache\*.wav*" -Force -ErrorAction SilentlyContinue`
  - **macOS / Linux:** `rm -f /tmp/lumei_dock_wav_cache/*.wav*`
- **Port 8080 already in use:** Change the port via `PORT=8081` or stop the previous Python process holding port `8080`.

---

## License

This project is open-source and licensed under the **GNU Affero General Public License v3.0 or later (`AGPL-3.0-or-later`)**. See the [LICENSE](LICENSE) file for full details.
