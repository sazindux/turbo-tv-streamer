"""Google Drive authentication, folder persistence, and resumable media uploads.

Loads an OAuth2 refresh token JSON from Colab Secrets (`GDRIVE_TOKEN`),
environment variable (`GDRIVE_TOKEN`), or a local `token.json` file with
zero interactive browser popups.
"""

from __future__ import annotations

import io
import json
import logging
import mimetypes
import os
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


def _load_token_json() -> Dict[str, Any]:
    """Load OAuth authorized_user JSON from Colab Secrets, env, or local file."""
    raw_token: Optional[str] = None

    # 1. Try Google Colab Secrets first
    try:
        from google.colab import userdata  # type: ignore

        raw_token = userdata.get("GDRIVE_TOKEN")
    except Exception:
        raw_token = None

    # 2. Fallback to environment variable
    if not raw_token:
        raw_token = os.environ.get("GDRIVE_TOKEN")

    # 3. Fallback to local token.json (for local testing)
    if not raw_token:
        local_token = Path("token.json")
        if local_token.is_file():
            raw_token = local_token.read_text(encoding="utf-8")

    if not raw_token or not raw_token.strip():
        raise RuntimeError(
            "Missing GDRIVE_TOKEN. Add your Google OAuth authorized_user JSON "
            "to Colab Secrets as 'GDRIVE_TOKEN' or set the GDRIVE_TOKEN env var."
        )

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


class DriveManager:
    """Thread-safe Google Drive manager for videos and bot session persistence."""

    def __init__(self, folder_name: str = "Telegram_Videos") -> None:
        self.folder_name = folder_name
        self._lock = threading.Lock()
        self._creds = self._build_credentials()
        self._folder_id: Optional[str] = None

    def _build_credentials(self) -> Credentials:
        token_info = _load_token_json()
        creds = Credentials.from_authorized_user_info(token_info, scopes=SCOPES)
        if not creds.valid or creds.expired or not creds.token:
            creds.refresh(Request())
        return creds

    def _get_service(self):
        """Return a fresh Drive v3 client with a guaranteed valid access token."""
        with self._lock:
            if not self._creds.valid or self._creds.expired or not self._creds.token:
                self._creds.refresh(Request())
            creds = self._creds
        return build("drive", "v3", credentials=creds, cache_discovery=False)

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
            mime_type = "video/mp4" if upload_name.lower().endswith(".mp4") else "application/octet-stream"

        service = self._get_service()
        metadata = {"name": upload_name, "parents": [folder_id]}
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
