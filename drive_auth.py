"""Google Drive authentication, folder persistence, and resumable media uploads.

Two authentication modes:

1. Default — Colab interactive browser login: uses Google Colab's built-in
   `google.colab.auth.authenticate_user()` Allow popup plus application default
   credentials (`google.auth.default()`) with
   `googleapiclient.discovery.build("drive", "v3")`. No Google Cloud OAuth
   client setup and no `GDRIVE_TOKEN` secret are required.
2. Optional zero-popup mode — when a `GDRIVE_TOKEN` Colab Secret, env var, or
   local `token.json` file provides an OAuth2 authorized-user JSON, the legacy
   refresh-token flow (`Credentials.from_authorized_user_info` + automatic
   refresh) is used instead.
"""

from __future__ import annotations

import io
import json
import logging
import mimetypes
import os
import secrets
import string
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload, MediaIoBaseUpload

logger = logging.getLogger("turbo_tv.drive")

SCOPES = ["https://www.googleapis.com/auth/drive"]
UPLOAD_CHUNK_SIZE = 100 * 1024 * 1024  # 100 MB chunks for high-speed Colab uploads
SESSION_FILE_PREFIX = ".bot_session_"


def generate_random_filename(ext: str = ".mp4", length: int = 12) -> str:
    """Return an unpredictable random filename such as ``x8k2m9p4q1v7.mp4``.

    The body is drawn from lowercase a-z + 0-9 with `secrets.choice`, so it is
    cryptographically random and carries no information about the original
    Telegram filename or media title (36^12 ~= 4.7e18 combinations). Only the
    normalized file extension is preserved so browsers/Drive can still serve
    the file correctly.
    """
    clean = "".join(ch for ch in str(ext).lower() if ch.isalnum())
    suffix = f".{clean}" if clean else ".mp4"
    if len(suffix) > 8:  # guard against pathological extensions
        suffix = suffix[:8]
    alphabet = string.ascii_lowercase + string.digits
    body = "".join(secrets.choice(alphabet) for _ in range(max(1, int(length))))
    return body + suffix


def _read_colab_secret(key: str) -> Optional[str]:
    """Read a Colab Secret without crashing when it is missing or blocked.

    Handles `SecretNotFoundError` (secret does not exist) and
    `NotebookAccessError` (notebook access toggle disabled) from
    `google.colab.errors`, plus any other Colab/userdata failure, by simply
    returning None so the caller can fall back to the browser-login path.
    """
    try:
        from google.colab import userdata  # type: ignore
    except Exception:
        return None

    try:
        return userdata.get(key)
    except Exception as exc:
        logger.info(
            "Colab secret '%s' not usable (%s); using browser login instead.",
            key,
            type(exc).__name__,
        )
        return None


def _load_optional_token_json() -> Optional[Dict[str, Any]]:
    """Return an OAuth authorized_user JSON when GDRIVE_TOKEN is explicitly set.

    Looks in Colab Secrets (`GDRIVE_TOKEN`), then the `GDRIVE_TOKEN` env var,
    then a local `token.json` file. Returns None when none is provided so the
    caller falls back to Colab's interactive browser login. A malformed or
    incomplete token still raises, because the user clearly opted in to the
    refresh-token mode.
    """
    raw_token: Optional[str] = _read_colab_secret("GDRIVE_TOKEN")

    # 2. Fallback to environment variable
    if not raw_token or not raw_token.strip():
        raw_token = os.environ.get("GDRIVE_TOKEN")

    # 3. Fallback to local token.json (for local/zero-popup testing)
    if not raw_token or not raw_token.strip():
        local_token = Path("token.json")
        if local_token.is_file():
            raw_token = local_token.read_text(encoding="utf-8")

    if not raw_token or not raw_token.strip():
        return None

    try:
        data = json.loads(raw_token)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"GDRIVE_TOKEN is not valid JSON: {exc}") from exc

    required_keys = {"client_id", "client_secret", "refresh_token"}
    missing = required_keys - set(data.keys())
    if missing:
        raise RuntimeError(
            f"GDRIVE_TOKEN JSON is missing required keys: {', '.join(sorted(missing))}"
        )

    return data


def _in_colab_kernel() -> bool:
    """True only inside a live Colab notebook kernel (popup-capable process).

    Detached subprocesses (e.g. `python bot.py` launched by the notebook) do
    not own the IPython ZMQ kernel shell, so they cannot complete the
    interactive browser popup and must rely on credentials granted earlier by
    the notebook kernel.
    """
    try:
        from IPython import get_ipython  # type: ignore
    except Exception:
        return False

    shell = get_ipython()
    return shell is not None and hasattr(shell, "kernel")


def _ensure_colab_default_credentials() -> None:
    """Ensure Google application default credentials exist for this process.

    Prefers credentials already granted by `google.colab.auth.authenticate_user()`
    (e.g. run in the notebook kernel before `bot.py` was launched). Only when
    running inside a live Colab kernel with no credentials yet does this
    trigger the interactive Allow popup itself; otherwise a clear RuntimeError
    explains how to authenticate.
    """
    try:
        import google.auth  # type: ignore
    except Exception as exc:  # pragma: no cover - google-auth ships with the client lib
        raise RuntimeError(
            "google-auth is required for Colab browser login "
            "(installed together with google-api-python-client)."
        ) from exc

    try:
        google.auth.default()
        return
    except Exception:
        pass

    if not _in_colab_kernel():
        raise RuntimeError(
            "No Google credentials found and GDRIVE_TOKEN is not set. Run the "
            "Colab launcher cell first (it calls auth.authenticate_user()), or "
            "provide GDRIVE_TOKEN via Colab Secrets/env/token.json."
        )

    try:
        from google.colab import auth  # type: ignore

        auth.authenticate_user()
    except Exception as exc:
        raise RuntimeError(f"Colab browser authentication failed: {exc}") from exc

    try:
        google.auth.default()
    except Exception as exc:
        raise RuntimeError(
            "Colab browser authentication completed but no default credentials "
            f"are available: {exc}"
        ) from exc


class DriveManager:
    """Thread-safe Google Drive manager for videos and bot session persistence.

    Authentication modes:
    - "oauth_token": a `GDRIVE_TOKEN` secret/env var/token.json was provided
      explicitly; uses the personal OAuth2 refresh-token with zero popups.
    - "colab_default" (default): uses Colab's built-in browser login
      (`google.colab.auth.authenticate_user()`) and application default
      credentials, exactly like the standard Colab Drive API workflow.
    """

    def __init__(self, folder_name: str = "Telegram_Videos") -> None:
        self.folder_name = folder_name
        self._lock = threading.Lock()
        self._auth_mode: str = "colab_default"
        self._creds = self._build_credentials()
        self._folder_id: Optional[str] = None

    def _build_credentials(self) -> Optional[Credentials]:
        token_info = _load_optional_token_json()
        if token_info is not None:
            creds = Credentials.from_authorized_user_info(token_info, scopes=SCOPES)
            if not creds.valid or creds.expired or not creds.token:
                creds.refresh(Request())
            self._auth_mode = "oauth_token"
            logger.info("Drive auth mode: oauth_token (GDRIVE_TOKEN, zero popup).")
            return creds

        # Default: Colab interactive browser login via application default creds.
        _ensure_colab_default_credentials()
        self._auth_mode = "colab_default"
        logger.info("Drive auth mode: colab_default (Colab browser login).")
        return None

    def _get_service(self):
        """Return a fresh Drive v3 client with a guaranteed valid access token."""
        with self._lock:
            if self._auth_mode == "oauth_token" and self._creds is not None:
                if not self._creds.valid or self._creds.expired or not self._creds.token:
                    self._creds.refresh(Request())
                return build(
                    "drive", "v3", credentials=self._creds, cache_discovery=False
                )
            # colab_default: metadata-backed ADC credentials refresh themselves.
            return build("drive", "v3", cache_discovery=False)

    def ensure_folder(self) -> str:
        """Locate or create the target folder in Google Drive and cache its ID."""
        if self._folder_id:
            return self._folder_id

        service = self._get_service()
        escaped_name = self.folder_name.replace("'", "\\'")
        query = (
            f"mimeType='application/vnd.google-apps.folder' "
            f"and name='{escaped_name}' and trashed=false"
        )
        res = (
            service.files()
            .list(q=query, spaces="drive", fields="files(id, name)", pageSize=5)
            .execute()
        )
        files = res.get("files", [])
        if files:
            self._folder_id = files[0]["id"]
            logger.info("Using Drive folder '%s' (%s)", self.folder_name, self._folder_id)
            return self._folder_id

        metadata = {
            "name": self.folder_name,
            "mimeType": "application/vnd.google-apps.folder",
        }
        created = service.files().create(body=metadata, fields="id").execute()
        self._folder_id = created["id"]
        logger.info("Created Drive folder '%s' (%s)", self.folder_name, self._folder_id)
        return self._folder_id

    @staticmethod
    def _session_filename(token_prefix: str) -> str:
        safe_prefix = "".join(ch for ch in str(token_prefix) if ch.isalnum() or ch in ("_", "-"))
        return f"{SESSION_FILE_PREFIX}{safe_prefix}.txt"

    def load_session_string(self, token_prefix: str) -> Optional[str]:
        """Load the persisted Pyrogram bot session string from Drive, if present."""
        folder_id = self.ensure_folder()
        filename = self._session_filename(token_prefix)
        service = self._get_service()

        query = (
            f"'{folder_id}' in parents and name='{filename}' and trashed=false"
        )
        res = (
            service.files()
            .list(q=query, spaces="drive", fields="files(id, name)", pageSize=1)
            .execute()
        )
        files = res.get("files", [])
        if not files:
            return None

        file_id = files[0]["id"]
        request = service.files().get_media(fileId=file_id)
        buf = io.BytesIO()
        downloader = MediaIoBaseDownload(buf, request)
        done = False
        while not done:
            _, done = downloader.next_chunk()

        session_str = buf.getvalue().decode("utf-8").strip()
        return session_str or None

    def save_session_string(self, token_prefix: str, session_string: str) -> str:
        """Persist or update the Pyrogram bot session string in Drive."""
        folder_id = self.ensure_folder()
        filename = self._session_filename(token_prefix)
        service = self._get_service()

        query = (
            f"'{folder_id}' in parents and name='{filename}' and trashed=false"
        )
        res = (
            service.files()
            .list(q=query, spaces="drive", fields="files(id)", pageSize=1)
            .execute()
        )
        files = res.get("files", [])
        media = MediaIoBaseUpload(
            io.BytesIO(session_string.strip().encode("utf-8")),
            mimetype="text/plain",
            resumable=False,
        )

        if files:
            file_id = files[0]["id"]
            service.files().update(fileId=file_id, media_body=media).execute()
            return file_id

        metadata = {"name": filename, "parents": [folder_id]}
        created = (
            service.files()
            .create(body=metadata, media_body=media, fields="id")
            .execute()
        )
        return created["id"]

    def upload_video(
        self,
        file_path: str,
        filename: Optional[str] = None,
        progress_callback: Optional[Callable[[int, int], None]] = None,
    ) -> Dict[str, Any]:
        """Upload a video file using 100 MB resumable chunks and grant anyone/reader access."""
        path = Path(file_path)
        if not path.is_file():
            raise FileNotFoundError(f"Upload source file not found: {file_path}")

        folder_id = self.ensure_folder()
        upload_name = filename or path.name
        total_size = path.stat().st_size
        mime_type, _ = mimetypes.guess_type(upload_name)
        if not mime_type:
            fallback_mimes = {
                ".mkv": "video/x-matroska",
                ".webm": "video/webm",
                ".avi": "video/x-msvideo",
                ".mov": "video/quicktime",
                ".ts": "video/mp2t",
            }
            mime_type = fallback_mimes.get(Path(upload_name).suffix.lower())
        if not mime_type:
            mime_type = "video/mp4" if upload_name.lower().endswith(".mp4") else "application/octet-stream"

        service = self._get_service()
        # Privacy: the Drive filename is a random token supplied by the caller.
        # Deliberately keep `description` empty and set NO `appProperties`, so
        # no original title, year, language, or Telegram filename can leak
        # into Drive metadata and be indexed/searched.
        metadata = {
            "name": upload_name,
            "parents": [folder_id],
            "description": "",
        }
        media = MediaFileUpload(
            str(path),
            mimetype=mime_type,
            chunksize=UPLOAD_CHUNK_SIZE,
            resumable=True,
        )

        request = service.files().create(
            body=metadata,
            media_body=media,
            fields="id, name, size",
        )

        response = None
        while response is None:
            status, response = request.next_chunk(num_retries=5)
            if status and progress_callback:
                uploaded = int(status.progress() * total_size)
                progress_callback(uploaded, total_size)

        if progress_callback:
            progress_callback(total_size, total_size)

        file_id = response["id"]

        # Make file viewable by Android TV browsers without Drive login
        try:
            service.permissions().create(
                fileId=file_id,
                body={"type": "anyone", "role": "reader"},
                fields="id",
            ).execute()
        except HttpError as exc:
            logger.warning("Failed to set anyone/reader permission on %s: %s", file_id, exc)

        return {
            "file_id": file_id,
            "name": response.get("name", upload_name),
            "size": int(response.get("size", total_size)),
            "preview_url": f"https://drive.google.com/file/d/{file_id}/preview",
            "view_url": f"https://drive.google.com/file/d/{file_id}/view",
        }

    def list_videos(self) -> List[Dict[str, Any]]:
        """List all non-session video files stored in the Drive folder."""
        folder_id = self.ensure_folder()
        service = self._get_service()

        items: List[Dict[str, Any]] = []
        page_token: Optional[str] = None
        query = f"'{folder_id}' in parents and trashed=false"

        while True:
            res = (
                service.files()
                .list(
                    q=query,
                    spaces="drive",
                    orderBy="createdTime desc",
                    fields="nextPageToken, files(id, name, size, createdTime, mimeType)",
                    pageSize=100,
                    pageToken=page_token,
                )
                .execute()
            )
            for f in res.get("files", []):
                name = f.get("name", "")
                if name.startswith(SESSION_FILE_PREFIX):
                    continue
                fid = f["id"]
                items.append(
                    {
                        "id": fid,
                        "name": name,
                        "size": int(f.get("size", 0) or 0),
                        "created_time": f.get("createdTime", ""),
                        "preview_url": f"https://drive.google.com/file/d/{fid}/preview",
                        "view_url": f"https://drive.google.com/file/d/{fid}/view",
                    }
                )
            page_token = res.get("nextPageToken")
            if not page_token:
                break

        return items

    def delete_file(self, file_id: str) -> None:
        """Permanently delete a single file from Google Drive."""
        service = self._get_service()
        service.files().delete(fileId=file_id).execute()

    def clean_videos(self) -> Tuple[int, int]:
        """Delete all non-session files in the Drive folder.

        Returns:
            Tuple of (deleted_count, freed_bytes).
        """
        videos = self.list_videos()
        deleted = 0
        freed_bytes = 0
        for item in videos:
            try:
                self.delete_file(item["id"])
                deleted += 1
                freed_bytes += item["size"]
            except HttpError as exc:
                logger.warning("Failed to delete Drive file %s: %s", item["id"], exc)
        return deleted, freed_bytes
