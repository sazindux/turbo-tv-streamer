# turbo-tv-streamer

Personal Telegram-to-Google-Drive video streamer designed for 1-click Google Colab deployment and Android TV browsers.

## Features
- **16x Pipelined MTProto Downloader**: Uses `pyrogram` + `tgcrypto` with 4 dedicated DC media sessions and 16 parallel `upload.GetFile` workers writing via `os.pwrite`.
- **Single-Login Persistence**: Saves the Pyrogram bot session string in your `Telegram_Videos` Google Drive folder (`.bot_session_<prefix>.txt`) to avoid repeated `ImportBotAuthorization` FloodWaits.
- **Zero-Popup Google Drive Auth**: Loads a personal OAuth2 Refresh Token JSON from Colab Secrets (`GDRIVE_TOKEN`), uploads in 100 MB resumable chunks, and returns fullscreen `/preview` and `/view` links.
- **Method A Sinhala Subtitle Engine**: Converts `.srt`, `.ass`, `.ssa`, `.vtt`, and `.zip` subtitles (or embedded MKV text tracks) to clean UTF-8 ASS v4+ using static hinted `Noto Sans Sinhala` TTF fonts with `-vf "ass=...:fontsdir=..."` and live 5-frame font-size previews.
- **Auto GPU Encoding**: Detects Colab T4 GPUs (`h264_nvenc`) with `libx264` CPU fallback.

## 1. Generate `GDRIVE_TOKEN` (One-Time Setup)

1. In [Google Cloud Console](https://console.cloud.google.com/), create a project, enable **Google Drive API**, configure an OAuth consent screen (External, add your Google email as a Test User), and create an **OAuth Client ID** of type **Desktop app**.
2. Download the credentials file as `credentials.json` and run this snippet once on your PC:

```bash
pip install google-auth-oauthlib
python -c "from google_auth_oauthlib.flow import InstalledAppFlow; flow = InstalledAppFlow.from_client_secrets_file('credentials.json', ['https://www.googleapis.com/auth/drive']); creds = flow.run_local_server(port=0); print(creds.to_json())"
```

3. Copy the printed JSON output—this is your `GDRIVE_TOKEN`.

## 2. Add Google Colab Secrets

Open Google Colab, click the **Key (Secrets)** icon in the left sidebar, and add these 5 secrets (enable notebook access for each):

| Secret Name | Value |
| :--- | :--- |
| `API_ID` | Numeric Telegram API ID from [my.telegram.org](https://my.telegram.org) |
| `API_HASH` | Telegram API Hash from [my.telegram.org](https://my.telegram.org) |
| `BOT_TOKEN` | Bot token from `@BotFather` |
| `OWNER_ID` | Your numeric Telegram user ID (from `@userinfobot`) |
| `GDRIVE_TOKEN` | Full JSON string generated in Step 1 |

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
2. Update `REPO_URL` at the top of Cell 1 with your GitHub repository URL.
3. Click **Runtime -> Run all**. Send any video file to your bot on Telegram.

## Bot Commands
- `/start` — Check bot status and encoder mode (NVENC GPU vs CPU).
- `/list` — List uploaded videos in `Telegram_Videos` with fullscreen TV `/preview` links.
- `/clean` — Delete all uploaded videos in `Telegram_Videos` (keeps your saved bot session file intact).
