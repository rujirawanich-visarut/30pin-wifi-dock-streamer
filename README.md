# 30-Pin Wi-Fi Dock Streamer (Lumei Sound Deck)

**Breathe new life into your classic 30-pin speaker dock—or any wired stereo—with CD-quality Wi-Fi audio and wireless phone control.**  
*Zero soldering. Zero jailbreaking. Zero monthly subscriptions.*

Turn an old **iPhone 4s** (iOS 7.1.2+) and a classic 30-pin speaker dock—like the **Geneva Sound System Model S**, **Yamaha PDX series**, **Bose SoundDock**, or **Bowers & Wilkins Zeppelin**—into a modern, lossless Wi-Fi music streamer controlled from the couch using your everyday smartphone.

> **✨ Bonus — Works with Modern Android Phones & Tablets Too!**  
> Don't have an old iPhone 4s? **Any modern Android smartphone or tablet** can also run the `/player` page in Chrome right out of the box (tested and verified!). Plug an Android phone or tablet into a **USB-C DAC**, **3.5mm AUX cable**, or **powered speakers / home Hi-Fi amp**, and turn it into a dedicated wireless CD-quality Wi-Fi streamer controlled from your main phone.

![Real-world setup of an iPhone 4s docked on a Yamaha PDX-30 30-pin speaker running the Wi-Fi player](assets/demo-setup-yamaha-pdx30.jpg)
*Real-world setup #1: An old iPhone 4s sitting in a classic Yamaha PDX-30 30-pin dock, armed and waiting for wireless commands over home Wi-Fi.*

---

## Give Your Beloved '90s RCA Stereo a Lossless Wi-Fi Soul

Still holding onto a favorite **'90s wooden speaker set or vintage Hi-Fi stereo** that only has classic red-and-white **RCA inputs**? You don't have to retire it—and you don't have to settle for a generic Bluetooth-with-DAC box that compresses your music and changes the warm, familiar tone you fell in love with decades ago.

Grab a **retired Android smartphone sitting in your drawer**—especially an older phone with a great built-in headphone DAC (or pair a modern Android phone/tablet with a USB-C DAC)—plug in a simple **3.5mm-to-RCA cable**, and open `/player` in Chrome. Overnight, your nostalgic '90s speakers get a **modern, lossless Wi-Fi brain** streaming uncompressed CD-quality audio (`16-bit / 44.1 kHz WAV`) straight into those classic analog knobs, controlled effortlessly from your everyday phone.

![Real-world setup of a classic 90s wooden Leona SWS-202 RCA speaker system paired with a spare Android smartphone running the Wi-Fi player](assets/demo-setup-90s-rca-android.jpg)
*Real-world setup #2: Giving a classic '90s wooden 2.1 RCA speaker system (Leona SWS-202) a second life—powered by a spare Android phone's built-in DAC and a simple 3.5mm-to-RCA cable streaming lossless 16-bit/44.1 kHz WAV over Wi-Fi.*

---

## Why Use This Instead of a Cheap Bluetooth Adapter?

Classic 30-pin docks from the 2000s and 2010s were built with serious acoustic cabinets and rich amplifiers that still outperform many modern smart speakers. Most of them sit in a closet today only because their connector is outdated or their old Bluetooth sounds flat.

Here is why this setup sounds noticeably better:

- **Wi-Fi Instead of Bluetooth Compression:** Regular tracks stream over your home Wi-Fi as uncompressed **CD-quality audio (16-bit / 44.1 kHz WAV)**—not squeezed through old Bluetooth 2.1 codecs.
- **Pure Analog 30-Pin Line-Out (or USB DAC on Android):** Your old iPhone 4s has a well-regarded built-in **Cirrus Logic audio chip (DAC)** feeding pure line-level audio directly through the 30-pin connector (bypassing the headphone jack and app equalizers). Or use a **modern Android phone/tablet** wired to a USB DAC or AUX input for equally clean results.
- **Instant Track Skips & Non-Stop Playback (`v1.4.0`):** Up to **3 upcoming songs** in your queue pre-load gently in the background with smart pacing (with live `⚡ Ready`, `⏳ Buffering...`, and `🔄 Retrying` badges on your remote) so skipping tracks feels instant without triggering YouTube rate-limits—and long 1-hour+ mixes or 24/7 radio streams play smoothly via native HLS streaming.
- **Your Daily Phone Stays in Your Hand:** Leave the iPhone 4s (or spare Android device) permanently docked and charging. Pick songs, scrub the timeline, see live dock connection status, and save favorite tracks right from your main phone's browser.
- **No Hardware Hacking:** No soldering boards, no jailbreaking, and no App Store downloads needed—everything runs right inside the web browser.

---

## What You Need

1. **A classic 30-pin speaker dock** (Geneva, Yamaha, Bose, B&W Zeppelin, Klipsch, etc.) — *or any AUX / USB-DAC speaker system if using an Android player*
2. **A dedicated Player device:**
   - An old **iPhone 4s** (or similar legacy iPhone/iPod touch running **iOS 7.1.2 or newer**) docked on your 30-pin speaker, **OR**
   - A **modern Android smartphone or tablet** (tested on latest Android + Chrome) connected to your speaker/DAC via USB-C or 3.5mm AUX
3. **A computer on the same Wi-Fi** (Windows PC, Mac, Linux laptop, or Raspberry Pi) to do the heavy lifting in the background
4. **Your everyday smartphone** (iPhone or Android) to act as your wireless remote control

---

## How It Works at a Glance

![Audio Data Pipeline Architecture — 30-Pin Wi-Fi Dock Streamer](assets/architecture-pipeline.jpeg)

In plain terms, the work is split across 4 simple stages so your player device never slows down or overheats:

1. **You pick the music (Your Main Phone):** Open the remote page (`/remote`) on your everyday phone to search YouTube, browse your own FLAC/WAV/MP3 collection, or ask **DJ Lumei** for a mood (like *"late night vocal jazz"* or *"warm acoustic piano"*). You'll also see live connection status for your player and buffer badges (`⚡ Ready`) for every queued song.
2. **Your computer prepares the audio (Host PC/Mac):** A lightweight Python app (`dock_streamer.py`) fetches and converts the audio into crisp CD-quality WAV—gently pre-loading up to **3 upcoming tracks** in the background with smart YouTube pacing so hitting *Next* is instant. *(For extra-long mixes over ~56 minutes or 24/7 live streams, it automatically switches to smooth Apple Native HLS 256 kbps AAC streaming—starting playback in 1–3 seconds.)*
3. **Your docked iPhone 4s (or Android phone/tablet) acts as a pure music receiver:** Because the computer did all the hard work, the player stays cool and idle—just receiving the clean Wi-Fi stream and converting it cleanly through its DAC.
4. **Your speaker fills the room:** Pure analog audio flows straight from the 30-pin dock connector (or Android AUX/USB DAC) into your speaker's amplifier.

![Why Does It Sound Better — Laptop as Digital Transport, Phone as Pure DAC](assets/why-it-sounds-better.jpeg)

---

## What You Can Play

Once connected, open the **Lumei Sound Deck** remote on your main phone and switch between three tabs:

- **📻 DJ Lumei (Smart Mood Radio — Free, No AI Key Needed):** Type the vibe you want in plain English or Thai, or tap one-click mood chips (*Vocal Jazz Live*, *BGM Piano*, *The First Take*, *Healing*, *AI Music*). It automatically filters out harsh remixes, bass boosts, and club edits to keep the sound relaxed and pleasant on home speakers.
- **▶️ YouTube Search & One-Tap Save:** Search any song or paste a YouTube link (even 2-hour ambient mixes or 24/7 live radio!). Love what you're hearing? Tap **`💾 Save`** on your remote to save that CD-quality WAV straight into your permanent local music folder.
- **💿 Your Own Lossless Library:** Drop your `.flac`, `.wav`, `.m4a`, or `.mp3` files into the `music_library` folder on your computer—they show up automatically on your remote ready to play.

---

## 10-Minute Setup Guide (No Coding Required)

### Step 1: Install the 3 Free Helper Tools on Your Computer

You only need to do this once on the computer that will run the music server:
- **Python 3.11+** (runs the app)
- **FFmpeg** (converts audio cleanly to CD quality)
- **Node.js** *(recommended so YouTube playback stays reliable)*

<details open>
<summary><strong>Windows (Quick Copy-Paste via PowerShell)</strong></summary>

Open **PowerShell** (click Start → type `PowerShell` → press Enter) and run these three commands one by one:

```powershell
winget install Python.Python.3.12
winget install Gyan.FFmpeg
winget install OpenJS.NodeJS.LTS
```

*Close and reopen PowerShell after installing so Windows recognizes the new tools.*

</details>

<details>
<summary><strong>macOS (Quick Copy-Paste via Terminal + Homebrew)</strong></summary>

Open **Terminal** and run:

```bash
brew install python ffmpeg node
```

*(Don't have Homebrew yet? Install it first from [brew.sh](https://brew.sh).)*

</details>

---

### Step 2: Download and Start the Music Server

**Option A — Download ZIP (Easiest if you don't use Git):**
1. Click the green **`<> Code`** button at the top of this GitHub page → **`Download ZIP`**.
2. Unzip the folder somewhere easy to find (for example, your Desktop or Documents).
3. Open **PowerShell** (Windows) or **Terminal** (Mac) inside that unzipped folder.

**Option B — Clone with Git:**
```bash
git clone https://github.com/rujirawanich-visarut/30pin-wifi-dock-streamer.git
cd 30pin-wifi-dock-streamer
```

**Install the Python packages (one-time) and start the server:**

On **Windows (PowerShell):**
```powershell
pip install -r requirements.txt
python -X utf8 dock_streamer.py
```

On **macOS / Linux (Terminal):**
```bash
pip3 install -r requirements.txt
python3 dock_streamer.py
```

When it starts, look at the terminal window—it will print **three exact web addresses** for your home Wi-Fi, looking something like this:
```text
Player URL  (iPhone 4s / Android) : http://192.168.1.100:8080/player
Remote URL  (Main Smartphone)     : http://192.168.1.100:8080/remote
Display URL (TV / Tablet Deck)    : http://192.168.1.100:8080/display
```

---

### Step 3: Connect Your Player & Remote and Hit Play

1. **On your Player device (old iPhone 4s docked on 30-Pin speaker — OR a modern Android phone/tablet wired to your speaker/DAC):**
   - Make sure it is connected to the **same Wi-Fi** as your computer.
   - Open **Safari** (on iPhone 4s) or **Chrome** (on Android) and go to the **Player URL** shown on your computer (ending in `/player`).
   - Tap the big **`TAP TO ARM DOCK`** button once (this unlocks browser audio playback).
   - **Pro Tip (iPhone 4s):** Tap **Share → Add to Home Screen** for a clean full-screen display, and set **Settings → General → Auto-Lock → Never** so your dock stays awake like a real Hi-Fi display.
   - **Pro Tip (Android Phone / Tablet):** Tap the Chrome menu (**⋮**) → **Add to Home screen**, plug in your charger + USB DAC / AUX cable, and keep screen timeout long (or enable *Stay awake while charging*) for uninterrupted multi-hour sessions.

2. **On your everyday smartphone (Remote Control):**
   - Open Safari or Chrome and go to the **Remote URL** (ending in `/remote`).
   - Check the green **`● iPhone 4s`** (player connected) indicator at the top, then pick a mood in **DJ Lumei**, search **YouTube**, or choose a song from **Local Library**—music will start pouring out of your speaker!

![Remote UI](assets/Remote%20UI.png)

---

## 🎛️ Vintage Analog Hi-Fi Deck Display (`/display`)

Want a classic '80s–'90s stereo faceplate sitting on your **desk laptop, tablet, or Smart TV** while your 30-pin dock plays? Open `http://<LAN_IP>:8080/display` (or launch the server with `--open-display`)—it streams **zero audio** itself so playback stays 100% dedicated to your `/player` device:

![Vintage Analog Hi-Fi Deck Display running on /display](assets/vintage-display-deck.png)

- **3 Switchable Live Visualizers (`V` key):** Toggle between **Dual Warm-Amber Analog VU Meters** (driven by real 10 Hz Stereo L/R RMS & 60 fps needle ballistics + `PEAK` LEDs), a **'90s 18-Bar VFD Spectrum Analyzer**, or **Floating Notes & Warm Particles**.
- **Album Art & Live Audio Badges:** Shows album cover art (or a spinning vinyl fallback) alongside hardware-style status LEDs (`PCM 16-BIT / 44.1 KHZ`, `NORM -14 LUFS` / `BIT-PERFECT`, and `● DOCK ARMED`).
- **Quick Add & Suggested Next:** Type any song or link into the top bar to play next immediately (automatically checks your local lossless library first before YouTube), or tap `+` on the **Suggested Next** strip to queue related tracks in one click.
- **Full Deck Control & Shortcuts:** Scrub the amber timeline, play/pause (`Space`), skip (`→`), save tracks (`↓`), repeat (`↻`), or go Fullscreen (`F`) with built-in screen Wake Lock.

---

## 📡 Multi-Zone Wi-Fi Speaker Broadcaster (`v1.6.0`)

Beyond your docked **iPhone 4s** or **Android `/player`**, the server can also act as a **local-network audio broadcaster**—streaming the exact same CD-quality WAV or HLS audio simultaneously to other **Google Cast–compatible Wi-Fi speakers** on your home Wi-Fi (such as **Audio Pro C5 MKII**, **Nest Audio**, **Chromecast Audio**, or **Google Home Speaker Groups**):

- **Pick Any Combination of Outputs:** Tick or untick **Web Player (30-Pin Dock)** plus **one or more Wi-Fi Cast speakers** right from `/remote` or `/display`, with independent per-zone volume sliders and a Master Cast volume control. Newly ticked speakers join playback mid-track automatically.
- **Perfect for Separated Zones:** Placing speakers in distinct areas—such as **Camping Zone A / Zone B / Lounge** or **Living Room / Kitchen / Patio**—works seamlessly because each zone hears only its own speaker while staying controlled from one playlist.
- **Same-Room Placement Tip (Avoiding Slight Echo):** If you place a docked iPhone 4s and an individual Cast speaker right next to each other in the *same* room, each device buffers HTTP audio independently, which can create a slight echo/offset between them.
  - **Pro Tip for Same-Room Cast Speakers:** Combine your Cast speakers into a **Speaker Group** inside the **Google Home** app first. Our server automatically discovers that Speaker Group as a single speaker and keeps them in tight, rock-solid sync!

---

## ⚡ Fastest Way: One-Shot Setup with an AI Agent

Using an AI coding agent (such as AGY, Codex, Antigravity, or Cursor)? Skip the manual steps—just copy and paste this prompt into your agent:
text
Please set up and run the GitHub repository "rujirawanich-visarut/30pin-wifi-dock-streamer" on this machine:
1. Check if Python 3.11+, FFmpeg, and Node.js are installed; install any missing tools (use winget on Windows or brew on macOS).
2. Clone the repository into a clean folder and install all dependencies from requirements.txt.
3. Start the server (use "python -X utf8 dock_streamer.py" on Windows, or "python3 dock_streamer.py" on macOS/Linux).
4. Ensure TCP port 8080 is reachable on my local Wi-Fi network, then print the exact /player and /remote URLs for me to open on my phones.
Use code with caution.

## Quick Troubleshooting

- **My phones can't open the web address:**
  - Make sure your computer, Player device, and main phone are all on the **exact same Wi-Fi network** (not Guest Wi-Fi or cellular data).
  - On Windows, set your Wi-Fi network profile to **Private** and allow **Python** / inbound **TCP Port 8080** through Windows Defender Firewall when prompted.
- **The remote shows `⚠ Tap Arm` or `⚠ Dock Offline`:**
  - Glance at your iPhone 4s or Android player screen—make sure the `/player` page is still open and tap **`TAP TO ARM DOCK`** once if prompted.
- **YouTube songs suddenly stop loading:**
  - YouTube changes its backend periodically. Update the YouTube helper with one command and restart the server:
    ```bash
    pip install -U yt-dlp
    ```
- **Music pauses when the screen turns off:**
  - Set **Auto-Lock → Never** (iPhone 4s) or keep the screen awake while charging (Android). On iOS 7.1.2, `v1.2.0+` also runs an automatic silent audio keep-alive loop during track changes so Safari won't sleep between songs.
- **Port 8080 is already in use:**
  - Close any older terminal window still running the server, or start it on another port (see *Advanced Configuration* below).

---

## Under the Hood: Technical Architecture & Advanced Config

<details>
<summary><strong>Click to expand engineering specs, v1.1–v1.4 architecture upgrades, environment variables, and cache details (for Developers & Technical Audiophiles)</strong></summary>

### Core Engineering Highlights
- **Single-File Host Server (`dock_streamer.py`):** Built with **FastAPI + Uvicorn + FFmpeg + yt-dlp**. Zero external databases, zero cloud APIs, zero LLM keys.
- **Hybrid Auto-Fallback Audio Router (600 MB Threshold):**
  - **Standard Tracks (`<= 600 MB` / `<= 56 min`):** Rendered to uncompressed **16-bit / 44.1 kHz Stereo WAV (PCM)** with finite RIFF headers and served via `FileResponse` with full `HTTP 206 Partial Content` and `Accept-Ranges: bytes` support required by iOS 7's `AppleCoreMedia` (and natively supported by Android Chrome).
  - **Long Mixes (`> 600 MB` / `> 56 min`) & 24/7 Live Streams (`v1.1.0+`, hardened `v1.3.1`):** Automatically switches to **Apple Native HLS v3** (`/stream/hls/{session_id}/index.m3u8` + 4-second **AAC 256 kbps** MPEG-TS `.ts` segments with path-traversal protection and `HTTP 206` support). Uses atomic playlist writes (`-hls_flags temp_file`), session-scoped file-backed `stderr` logs + `--no-progress` (eliminating Windows 4 KB pipe deadlocks on long mixes), and resilient `yt-dlp` retries/timeouts (`--retries 10`, `--fragment-retries 10`, `--socket-timeout 20`). Long VoD mixes use `#EXT-X-PLAYLIST-TYPE:EVENT` (starting at `0:00` in ~1–3s), while 24/7 live streams use a bounded 8-segment rolling window (`delete_segments+temp_file`).
- **Smart-Paced Queue Pre-Buffering, Backoff & In-Flight Handoff (`v1.3.0–v1.4.0`):**
  - Sequentially pre-renders up to **3 upcoming WAV tracks** (`MAX_PREBUFFER_TRACKS = 3`, configurable) under a **1.5 GB** total temp cap (`MAX_PREBUFFER_BYTES`) with configurable YouTube pacing (`PREBUFFER_YOUTUBE_DELAY_SEC = 10.0s` + jitter) to prevent burst rate-limiting, while Local files and `Play Now`/`Next` remain immediate.
  - **Resilient Retry Visibility:** Bot-check / `429` errors enter timed exponential backoff (`30s → 90s → 180s`) with temporary global YouTube background cooldown (transient errors back off `5s → 15s → 30s`), surfaced transparently as **`🔄 Retrying (n/3 · Xs)`** or **`⚠ Failed`** badges with a one-tap **`↻ Retry`** button on `/remote`.
  - **In-Flight Handoff & Triple-Layer End Detection:** Pressing `Next` onto a track mid-buffer smoothly adopts the active download, while ES5 `ended`, 1.5s polling + `timeupdate`, and a pause-aware server WAV watchdog keep playback advancing reliably.
- **iOS 7.1.2 Keep-Alive, Bulletproof ES5 Receiver & Live Telemetry (`v1.2.0+`):**
  - `/player` is written in **100% Strict ES5 JavaScript** (`var`, `XMLHttpRequest`, `JSON.parse`) and legacy CSS (`display: table/table-cell`, `px/%`)—ensuring rock-solid compatibility from **iOS 7.1.2 Safari** all the way to **modern Android Chrome**.
  - Loops a lightweight 2-second `/stream/silence.wav` (`352 KB`) during `buffering` and armed `idle` states so iOS 7 Safari won't suspend WebKit/JS timers during long renders.
  - Protected against silent XHR polling deadlocks via `xhr.timeout = 4500`, stale-lock watchdog (`> 5500ms`), and multi-step playback retries (`700ms / 1800ms / 3500ms`).
  - Live `/player` heartbeats (`player_online` & `player_armed`) feed real-time status pills (`● iPhone 4s`, `⚠ Tap Arm`, `⚠ Dock Offline`) directly to `/remote`.
- **Interactive Seek Bar (WAV Mode):** Drag-locked timeline scrubber with snapback protection and watchdog resync; automatically disables WAV-only Seek Bar and One-Tap Save while streaming HLS.
- **Lumei DJ Console (LLM-Compiled Edge Heuristics):** Mood taxonomies, EN/TH natural-language filler decontamination, acoustic quality anchors, and negative genre filters are compiled directly into deterministic Python heuristics querying the YouTube Innertube API locally in `< 1–2s` with zero LLM API calls.
- **Zero-Leak Maintenance-Free Temp Cache (`v1.3.0+`):**
  - Always cleans temp staging (`%TEMP%\lumei_dock_wav_cache` on Windows or `/tmp/lumei_dock_wav_cache` on macOS/Linux) down to **`silence.wav` only** on startup, stop, server shutdown (`atexit`, `Ctrl+C`, Windows `SetConsoleCtrlHandler` console close), and automatically after **3 minutes (`180s`)** if all clients go offline.

### Optional Environment Variables

By default, `dock_streamer.py` scans `./music_library` (auto-created on startup) and binds to `0.0.0.0:8080`.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MUSIC_LIBRARY_DIR` | `./music_library` | Folder scanned recursively for `.flac`, `.wav`, `.m4a`, `.mp3` and target folder for One-Tap Save |
| `PORT` | `8080` | Plain HTTP port (plain HTTP avoids legacy iOS 7 TLS/SSL certificate errors) |
| `HOST` | `0.0.0.0` | Network interface bind address |
| `MAX_PREBUFFER_TRACKS` | `3` | Maximum upcoming queue tracks pre-buffered in the background |
| `PREBUFFER_YOUTUBE_DELAY_SEC` | `10.0` | Minimum pacing delay (seconds, plus `0–2.5s` jitter) between consecutive YouTube background pre-buffers |
| `PREBUFFER_MAX_RETRIES` | `3` | Automatic background retry count before marking a failed queue track as `Failed` |

**Linux / macOS example:**
```bash
export MUSIC_LIBRARY_DIR="/path/to/your/lossless/music"
export PORT=8080
python3 dock_streamer.py
```

**Windows (PowerShell) example:**
```powershell
$env:MUSIC_LIBRARY_DIR = "D:\Music"
$env:PORT = "8080"
python -X utf8 dock_streamer.py
```

### Manual Temp Cache Cleanup (Optional)
After an abrupt power loss, you can safely clear leftover temporary files:
- **Windows (PowerShell):** `Remove-Item "$env:TEMP\lumei_dock_wav_cache\*" -Recurse -Force -ErrorAction SilentlyContinue`
- **macOS / Linux:** `rm -rf /tmp/lumei_dock_wav_cache/*`

</details>

---

## Changelog

See [CHANGELOG.md](CHANGELOG.md) for the full version history (v1.1.0 Native HLS v3 fallback, v1.2.0 iOS 7 Keep-Alive & Dock Telemetry, v1.3.0–v1.3.1 Rolling Queue Pre-Buffering & HLS Pipe Deadlock Fix, v1.4.0–v1.4.1 Smart Queue Pacing, `.opus` & Local Cache Lookup, v1.5.0 Vintage Analog Hi-Fi Deck Display & 3-Mode Normalization, and v1.6.0 Multi-Zone Google Cast Broadcasting & Per-Zone Volume).

---

## Acknowledgments

This project is built on top of several outstanding open-source tools and libraries. Special thanks to their maintainers and contributors:

* **[yt-dlp](https://github.com/yt-dlp/yt-dlp)** — Feature-rich command-line audio/video extractor used to retrieve YouTube streams and metadata.
* **[FFmpeg](https://ffmpeg.org/)** ([GitHub Mirror](https://github.com/FFmpeg/FFmpeg)) — Multimedia framework powering lossless 16-bit/44.1 kHz WAV transcoding and Apple Native HLS streaming.
* **[FastAPI](https://github.com/fastapi/fastapi)** — Modern, high-performance Python web framework driving the host server, REST endpoints, and HTTP byte-range streaming.
* **[Uvicorn](https://github.com/Kludex/uvicorn)** — Lightweight ASGI web server running the local Python backend smoothly over home Wi-Fi.

## License

This project is open-source and licensed under the **GNU Affero General Public License v3.0 or later (`AGPL-3.0-or-later`)**. See the [LICENSE](LICENSE) file for full details.

## Disclaimer

This project is intended strictly for personal, non-commercial, and educational use to repurpose legacy audio hardware.
• Third-Party Services & Terms of Service: This software uses third-party tools (such as yt-dlp) to retrieve audio streams. Fetching audio, downloading media, or bypassing advertisements from platforms like YouTube may violate their Terms of Service (ToS), even if you hold an active YouTube Premium subscription.
• Account Safety (Do Not Use Personal Cookies): By default, this app operates without logging into any account. Do not configure or link your personal Google/YouTube browser cookies to yt-dlp to bypass bot checks or rate limits, as doing so may result in your personal account being flagged, restricted, or permanently suspended.
• Copyright & User Responsibility: This repository does not host, distribute, or provide any copyrighted audio files. Users are solely responsible for ensuring that their use of this tool complies with applicable copyright laws and the terms of service of any third-party platforms they access. The author assumes no liability for any misuse or resulting consequences.
