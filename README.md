# 30-Pin Wi-Fi Dock Streamer (Lumei Sound Deck)

**Breathe new life into your classic 30-pin speaker dock—with CD-quality Wi-Fi audio and wireless phone control.**  
*Zero soldering. Zero jailbreaking. Zero monthly subscriptions.*

Turn an old **iPhone 4s** (iOS 7.1.2+) and a beloved 30-pin speaker dock—like the **Geneva Sound System Model S**, **Yamaha PDX series**, **Bose SoundDock**, or **Bowers & Wilkins Zeppelin**—into a modern, lossless Wi-Fi music streamer that you control from the couch using your everyday smartphone.

![Real-world setup of an iPhone 4s docked on a Yamaha PDX-30 30-pin speaker running the Wi-Fi player](assets/demo-setup-yamaha-pdx30.jpg)
*Real-world setup: An old iPhone 4s sitting in a classic Yamaha PDX-30 30-pin dock, armed and waiting for wireless commands over home Wi-Fi.*

---

## Why Use This Instead of a Cheap Bluetooth Adapter?

Classic 30-pin docks from the 2000s and 2010s were built with serious wooden/acoustic cabinets and rich amplifiers that still outperform many modern smart speakers. Most of them sit in a closet today only because their connector is outdated or their old Bluetooth sounds flat.

Here is why this setup sounds noticeably better:

- **Wi-Fi Instead of Bluetooth Compression:** Regular tracks stream over your home Wi-Fi as uncompressed **CD-quality audio (16-bit / 44.1 kHz WAV)**—not squeezed through old Bluetooth 2.1 codecs.
- **Pure Analog 30-Pin Line-Out:** Your old iPhone 4s has a well-regarded built-in **Cirrus Logic audio chip (DAC)**. Because it feeds the speaker directly through the 30-pin dock connector (bypassing the headphone jack and app equalizers), you get full dynamic range and a wide, warm soundstage.
- **Your Daily Phone Stays in Your Hand:** Leave the old iPhone 4s permanently docked and charging. Pick songs, scrub the timeline, build queues, and save favorite tracks right from your main phone's browser.
- **No Hardware Hacking:** No soldering boards, no jailbreaking, and no App Store downloads needed on the old iPhone—everything runs right inside Safari.

---

## What You Need

1. **A classic 30-pin speaker dock** (Geneva, Yamaha, Bose, B&W Zeppelin, Klipsch, etc.)
2. **An old iPhone 4s** (or similar legacy iPhone/iPod touch running **iOS 7.1.2 or newer**) that can still join your home Wi-Fi
3. **A computer on the same Wi-Fi** (Windows PC, Mac, Linux laptop, or Raspberry Pi) to do the heavy lifting in the background
4. **Your everyday smartphone** (iPhone or Android) to act as your wireless remote control

---

## How It Works at a Glance

![Audio Data Pipeline Architecture — 30-Pin Wi-Fi Dock Streamer](assets/architecture-pipeline.jpg)

In plain terms, the work is split across 4 simple stages so your old iPhone never slows down or overheats:

1. **You pick the music (Your Main Phone):** Open the remote page on your everyday phone to search YouTube, browse your own FLAC/WAV/MP3 collection, or ask **DJ Lumei** for a mood (like *"late night vocal jazz"* or *"warm acoustic piano"*).
2. **Your computer prepares the audio (Host PC/Mac):** A lightweight Python app (`dock_streamer.py`) downloads and converts the audio into crisp CD-quality WAV—pre-loading the next song in your queue so transitions happen seamlessly. *(For extra-long mixes over ~56 minutes or live radio streams, it automatically switches to smooth 320 kbps MP3 streaming.)*
3. **The docked iPhone 4s acts as a pure music receiver:** Because the computer did all the hard work, the iPhone 4s stays cool and idle—just receiving the clean Wi-Fi stream and converting it through its Cirrus Logic DAC.
4. **Your 30-pin dock fills the room:** Pure analog line-level audio goes straight from the 30-pin connector into your dock's built-in amplifier and speakers.

---

## What You Can Play

Once connected, open the **Lumei Sound Deck** remote on your main phone and switch between three tabs:

- **📻 DJ Lumei (Smart Mood Radio — Free, No AI Key Needed):** Type the vibe you want in plain English or Thai, or tap one-click mood chips (*Vocal Jazz Live*, *BGM Piano*, *The First Take*, *Healing*, *AI Music*). It automatically filters out harsh remixes, bass boosts, and club edits to keep the sound relaxed and pleasant on home speakers.
- **▶️ YouTube Search & One-Tap Save:** Search any song or paste a YouTube link. Love what you're hearing? Tap **`💾 Save`** on your remote to save that CD-quality WAV straight into your permanent local music folder.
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

When it starts, look at the terminal window—it will print **two exact web addresses** for your home Wi-Fi, looking something like this:
```text
Player URL (iPhone 4s / iOS 7.1.2): http://192.168.1.100:8080/player
Remote URL (Main Smartphone)      : http://192.168.1.100:8080/remote
```

---

### Step 3: Connect Your Two Phones and Hit Play

1. **On the old iPhone 4s (docked on your speaker):**
   - Make sure it is connected to the **same Wi-Fi** as your computer.
   - Open **Safari** and type the **Player URL** shown on your computer (ending in `/player`).
   - Tap the big **`TAP TO ARM DOCK`** button once (this unlocks audio playback in old Safari).
   - **Pro Tip:** In Safari, tap **Share → Add to Home Screen** for a clean full-screen display, and set **Settings → General → Auto-Lock → Never** so your dock stays awake like a real Hi-Fi display.

2. **On your everyday smartphone:**
   - Open Safari or Chrome and go to the **Remote URL** (ending in `/remote`).
   - Pick a mood in **DJ Lumei**, search **YouTube**, or choose a song from **Local Library**—music will start pouring out of your 30-pin speaker dock!

---

## Quick Troubleshooting

- **My phones can't open the web address:**
  - Make sure your computer, iPhone 4s, and main phone are all on the **exact same Wi-Fi network** (not Guest Wi-Fi or cellular data).
  - On Windows, set your Wi-Fi network profile to **Private** and allow **Python** / inbound **TCP Port 8080** through Windows Defender Firewall when prompted.
- **YouTube songs suddenly stop loading:**
  - YouTube changes its backend periodically. Update the YouTube helper with one command and restart the server:
    ```bash
    pip install -U yt-dlp
    ```
- **Music stops when the iPhone 4s screen turns off:**
  - Set **Settings → General → Auto-Lock → Never** on the iPhone 4s (it stays charged while sitting in the 30-pin dock anyway).
- **Port 8080 is already in use:**
  - Close any older terminal window still running the server, or start it on another port (see *Advanced Configuration* below).

---

## Under the Hood: Technical Architecture & Advanced Config

<details>
<summary><strong>Click to expand engineering specs, environment variables, and cache details (for Developers & Technical Audiophiles)</strong></summary>

### Core Engineering Highlights
- **Single-File Host Server (`dock_streamer.py`):** Built with **FastAPI + Uvicorn + FFmpeg + yt-dlp**. Zero external databases, zero cloud APIs, zero LLM keys.
- **Hybrid Audio Router (600 MB Threshold):**
  - **Standard Tracks (`<= 600 MB` / `<= 56 min`):** Rendered to uncompressed **16-bit / 44.1 kHz Stereo WAV (PCM)** with finite RIFF headers and served via `FileResponse` with full `HTTP 206 Partial Content` and `Accept-Ranges: bytes` support required by iOS 7's `AppleCoreMedia`.
  - **Long Mixes (`> 600 MB` / `> 56 min`) & Live Streams:** Automatically falls back to real-time **Chunked MP3 320 kbps CBR** piping (`yt-dlp -> ffmpeg -f mp3 -b:a 320k -fflags nobuffer -flush_packets 1 pipe:1`) with zero disk staging.
- **Double-Buffer Pre-Rendering & Triple-Layer Auto-Play:**
  - While Track 1 plays, the host pre-renders Track 2 (`next_<id>.wav`) in the background for 0-second track promotion.
  - **Triple-Layer End Detection** works around legacy iOS 7 Safari `<audio>` quirks using: (1) ES5 `addEventListener("ended")`, (2) 1.5s polling + `timeupdate` checks, and (3) a pause-aware server-side WAV duration watchdog.
- **Interactive Seek Bar (WAV Mode):** Drag-locked timeline scrubber with snapback protection and watchdog resync; automatically locks in live `MP3-320` pipe mode.
- **100% Strict Legacy iOS 7.1.2 Compatibility:** `/player` uses strictly **ES5 JavaScript** (`var`, `XMLHttpRequest`, `JSON.parse`) and legacy CSS (`display: table/table-cell`, `px/%`) with zero ES6+ syntax, Flexbox, or CSS custom properties.
- **Lumei DJ Console (LLM-Compiled Edge Heuristics):** Mood taxonomies, EN/TH natural-language filler decontamination, acoustic quality anchors, and negative genre filters are compiled directly into deterministic Python heuristics querying the YouTube Innertube API locally in `< 1–2s` with zero LLM API calls.
- **Maintenance-Free Temp Cache:** Strictly caps staged temp files (`%TEMP%\lumei_dock_wav_cache` on Windows or `/tmp/lumei_dock_wav_cache` on macOS/Linux) to a maximum of **2 WAV files** (`current` + `next`), auto-purging on track change, queue edit, stop, or shutdown.

### Optional Environment Variables

By default, `dock_streamer.py` scans `./music_library` (auto-created on startup) and binds to `0.0.0.0:8080`.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MUSIC_LIBRARY_DIR` | `./music_library` | Folder scanned recursively for `.flac`, `.wav`, `.m4a`, `.mp3` and target folder for One-Tap Save |
| `PORT` | `8080` | Plain HTTP port (plain HTTP avoids legacy iOS 7 TLS/SSL certificate errors) |
| `HOST` | `0.0.0.0` | Network interface bind address |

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
After an abrupt power loss, you can safely clear leftover temporary WAV files:
- **Windows (PowerShell):** `Remove-Item "$env:TEMP\lumei_dock_wav_cache\*.wav*" -Force -ErrorAction SilentlyContinue`
- **macOS / Linux:** `rm -f /tmp/lumei_dock_wav_cache/*.wav*`

</details>

---

## License

This project is open-source and licensed under the **GNU Affero General Public License v3.0 or later (`AGPL-3.0-or-later`)**. See the [LICENSE](LICENSE) file for full details.
