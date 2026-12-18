"""Local configuration template for turbo-tv-streamer.

On Google Colab, store these values in Colab Secrets instead of committing
a real config.py file. For local runs, copy this file to `config.py`.
"""

API_ID = 12345678
API_HASH = "your_telegram_api_hash"
BOT_TOKEN = "123456789:your_telegram_bot_token"
OWNER_ID = 123456789  # Your numeric Telegram user ID

# Parallel upload.GetFile workers (clamped to 2-4; conservative parallelism
# avoids Telegram DC disconnects like "Connection lost" / "Broken pipe")
CONCURRENCY = 4

# Local Colab SSD directories
DOWNLOAD_DIR = "/content/tmp_downloads"
FONTS_DIR = "/content/custom_fonts"

# Target Google Drive folder name
DRIVE_FOLDER_NAME = "Telegram_Videos"

# Google Drive auth: on Colab the browser Allow popup (auth.authenticate_user())
# is used by default — nothing to configure here. For optional zero-popup runs,
# provide an OAuth authorized-user JSON via the GDRIVE_TOKEN Colab Secret/env
# var or a local token.json file.
