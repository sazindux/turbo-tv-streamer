# turbo-tv-streamer

Personal Telegram-to-Google-Drive video streamer designed for 1-click Google Colab deployment and Android TV browsers.

## Features
- **Resilient Pipelined MTProto Downloader**: Uses `pyrogram` + `tgcrypto` with 2-4 dedicated DC media sessions (one per worker, conservative by default to avoid DC disconnects) writing via `os.pwrite`. Transient socket errors (`Connection lost`, `[Errno 32] Broken pipe`, timeouts) no longer abort the download: the broken session is safely recreated and the exact chunk offset retried with exponential backoff (1s/2s/4s/8s/16s, up to 5 retries per chunk), `FloodWait` sleeps the requested time and retries, and the job aborts only when a chunk exceeds the retry budget.
- **Single-Login Persistence**: Saves the Pyrogram bot session string in your `Telegram_Videos` Google Drive folder (`.bot_session_<prefix>.txt`) to avoid repeated `ImportBotAuthorization` FloodWaits.
- **Automatic Colab Drive Auth (default)**: Uses Google Colab's built-in browser login (`google.colab.auth.authenticate_user()`), so there is **no Google Cloud OAuth setup and no `GDRIVE_TOKEN` secret required** — just click Allow in the popup. Uploads in 100 MB resumable chunks and returns fullscreen `/preview` and `/view` links.
- **Optional Zero-Popup Mode**: Set a personal OAuth2 Refresh Token JSON (`GDRIVE_TOKEN`) in Colab Secrets to skip the popup entirely (headless/scheduled runs).
- **Randomized Drive Filenames (Anti-Indexing)**: Every upload is stored in Drive under an unpredictable random name (e.g. `x8k2m9p4q1v7.mp4`) with an empty description and no appProperties — no movie titles, years, languages, or Telegram filenames ever reach Drive metadata. The original title is shown only in your private Telegram chat next to each link.
- **Method A Sinhala Subtitle Engine**: Converts `.srt`, `.ass`, `.ssa`, `.vtt`, and `.zip` subtitles (or embedded MKV text tracks) to clean UTF-8 ASS v4+ using static hinted `Noto Sans Sinhala` TTF fonts with `-vf "ass=...:fontsdir=..."` and live 5-frame font-size previews.
- **Auto GPU Encoding**: Detects Colab T4 GPUs (`h264_nvenc`) with `libx264` CPU fallback.

## 1. Add Google Colab Secrets

Open Google Colab, click the **Key (Secrets)** icon in the left sidebar, and add these 4 secrets (enable notebook access for each):

| Secret Name | Value | Required |
| :--- | :--- | :--- |
| `API_ID` | Numeric Telegram API ID from [my.telegram.org](https://my.telegram.org) | Yes |
| `API_HASH` | Telegram API Hash from [my.telegram.org](https://my.telegram.org) | Yes |
| `BOT_TOKEN` | Bot token from `@BotFather` | Yes |
| `OWNER_ID` | Your numeric Telegram user ID (from `@userinfobot`) | Yes |
| `GDRIVE_TOKEN` | OAuth refresh-token JSON (see Section 2) | **No — optional** |

That's it for Drive access: when `GDRIVE_TOKEN` is not set, the launcher automatically runs `google.colab.auth.authenticate_user()` in the notebook and a Google **Allow popup** appears once per runtime session to grant Drive access with your Colab account.

## 2. Optional: `GDRIVE_TOKEN` (Zero-Popup / Headless Mode)

Skip this section entirely if you are happy with the standard Colab browser popup login. Generate a `GDRIVE_TOKEN` only if you want fully unattended runs (e.g. scheduled runtimes) with no popup:

1. In [Google Cloud Console](https://console.cloud.google.com/), create a project, enable **Google Drive API**, configure an OAuth consent screen (External, add your Google email as a Test User), and create an **OAuth Client ID** of type **Desktop app**.
2. Download the credentials file as `credentials.json` and run this snippet once on your PC:

```bash
pip install google-auth-oauthlib
python -c "from google_auth_oauthlib.flow import InstalledAppFlow; flow = InstalledAppFlow.from_client_secrets_file('credentials.json', ['https://www.googleapis.com/auth/drive']); creds = flow.run_local_server(port=0); print(creds.to_json())"
```

3. Copy the printed JSON output—this is your `GDRIVE_TOKEN`. Add it to Colab Secrets (or set it as the `GDRIVE_TOKEN` env var / place it in a local `token.json`). The bot detects it automatically and switches to the zero-popup refresh-token flow.

## 3. Push to GitHub

```bash
cd turbo-tv-streamer
git init
git add .
git commit -m "Initial commit: turbo-tv-streamer"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/turbo-tv-streamer.git
git push -u origin main
```

## 4. 1-Click Run on Google Colab

1. Open `colab_run.ipynb` in Google Colab (select **Runtime -> Change runtime type -> T4 GPU** if you plan to burn in subtitles).
2. `REPO_URL` in Cell 1 is pre-filled with `https://github.com/sazindux/turbo-tv-streamer.git` — update it only if you forked the repository.
3. Click **Runtime -> Run all**. If `GDRIVE_TOKEN` is not set, approve the Google **Allow popup** that appears in Cell 2 (this authenticates Drive via `auth.authenticate_user()` before `bot.py` starts). Then send any video file to your bot on Telegram.
4. Re-running works safely: the launcher resets its working directory, reuses the existing clone (set `FORCE_RECLONE = True` in Cell 1 to pull the latest commit) and stops any previous bot instance before starting a new one.

## Bot Commands
- `/start` — Check bot status and encoder mode (NVENC GPU vs CPU).
- `/list` — List uploaded videos in `Telegram_Videos` with fullscreen TV `/preview` links.
- `/clean` — Delete all uploaded videos in `Telegram_Videos` (keeps your saved bot session file intact).
