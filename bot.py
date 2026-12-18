"""Turbo TV Streamer Bot — 16x Pipelined Telegram-to-Google-Drive Streamer.

Designed for 1-click Google Colab deployment and Android TV browser playback.
Features:
- Single-login Pyrogram session persistence in Google Drive
- Startup FloodWait automatic countdown retry loop
- Resilient parallel upload.GetFile downloader: one dedicated MTProto media
  session per worker with automatic session recreation and exponential backoff
- Method A ASS v4+ Sinhala subtitle burn-in with live 5-frame font-size previews
- Minimalist emoji-free, blockquote-free HTML UI (<b> and <code> only)
"""

from __future__ import annotations

import asyncio
import html
import logging
import math
import os
import shutil
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

from pyrogram import Client, filters, raw
from pyrogram.enums import ParseMode
from pyrogram.errors import (
    AuthKeyUnregistered,
    FileMigrate,
    FileReferenceExpired,
    FloodWait,
    MessageNotModified,
    RPCError,
    SessionRevoked,
)
from pyrogram.file_id import FileId
from pyrogram.session import Auth, Session
from pyrogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaPhoto,
    Message,
)

from drive_auth import DriveManager, generate_random_filename
from subtitle_engine import (
    DEFAULT_FONTS_DIR,
    SUPPORTED_SUB_EXTENSIONS,
    DialogueEvent,
    MediaInfo,
    burn_subtitles_to_mp4,
    convert_to_clean_ass,
    default_font_size,
    ensure_sinhala_fonts,
    extract_embedded_subtitle,
    extract_subtitle_from_zip,
    generate_preview_screenshots,
    has_nvenc_gpu,
    probe_media,
    remux_to_mp4,
    select_preview_timestamps,
)

# Suppress noisy Pyrogram warning logs
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logging.getLogger("pyrogram").setLevel(logging.ERROR)
logging.getLogger("googleapiclient.discovery_cache").setLevel(logging.ERROR)
logger = logging.getLogger("turbo_tv.bot")


# ---------------------------------------------------------------------------
# Configuration loader (Colab Secrets -> Environment -> local config.py)
# ---------------------------------------------------------------------------
def _get_secret(key: str, default: Optional[str] = None) -> Optional[str]:
    try:
        from google.colab import userdata  # type: ignore

        val = userdata.get(key)
        if val is not None and str(val).strip() != "":
            return str(val).strip()
    except Exception:
        pass

    env_val = os.environ.get(key)
    if env_val is not None and env_val.strip() != "":
        return env_val.strip()

    try:
        import config  # type: ignore

        cfg_val = getattr(config, key, None)
        if cfg_val is not None and str(cfg_val).strip() != "":
            return str(cfg_val).strip()
    except Exception:
        pass

    return default


def load_config() -> Dict[str, object]:
    api_id_raw = _get_secret("API_ID")
    api_hash = _get_secret("API_HASH")
    bot_token = _get_secret("BOT_TOKEN")
    owner_id_raw = _get_secret("OWNER_ID")

    missing = [
        name
        for name, val in (
            ("API_ID", api_id_raw),
            ("API_HASH", api_hash),
            ("BOT_TOKEN", bot_token),
            ("OWNER_ID", owner_id_raw),
        )
        if not val
    ]
    if missing:
        raise RuntimeError(f"Missing required configuration values: {', '.join(missing)}")

    return {
        "API_ID": int(api_id_raw),  # type: ignore[arg-type]
        "API_HASH": str(api_hash),
        "BOT_TOKEN": str(bot_token),
        "OWNER_ID": int(owner_id_raw),  # type: ignore[arg-type]
        "CONCURRENCY": int(_get_secret("CONCURRENCY", "4") or "4"),
        "DOWNLOAD_DIR": _get_secret("DOWNLOAD_DIR", "/content/tmp_downloads") or "/content/tmp_downloads",
        "FONTS_DIR": _get_secret("FONTS_DIR", DEFAULT_FONTS_DIR) or DEFAULT_FONTS_DIR,
        "DRIVE_FOLDER_NAME": _get_secret("DRIVE_FOLDER_NAME", "Telegram_Videos") or "Telegram_Videos",
    }


# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------
def format_size(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    for unit in ("KB", "MB", "GB", "TB"):
        num_bytes_f = num_bytes / 1024.0
        if num_bytes_f < 1024.0:
            return f"{num_bytes_f:.2f} {unit}"
        num_bytes = int(num_bytes_f)
    return f"{num_bytes:.2f} PB"


def format_duration(seconds: float) -> str:
    total = max(0, int(seconds))
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h:02d}:{m:02d}:{s:02d}"
    return f"{m:02d}:{s:02d}"


def safe_filename(name: str) -> str:
    cleaned = "".join(ch if ch not in '/\\:*?"<>|' else "_" for ch in name).strip()
    return cleaned or "video.mp4"


def esc(text: object) -> str:
    return html.escape(str(text), quote=False)


# ---------------------------------------------------------------------------
# Resilient Pipelined MTProto Downloader (dedicated media session per worker)
# ---------------------------------------------------------------------------
CHUNK_SIZE = 1024 * 1024  # 1 MiB (valid Telegram upload.GetFile limit)

# Conservative parallelism: too many concurrent upload.GetFile invocations over
# a few media sockets triggers DC disconnects ("Connection lost" /
# "[Errno 32] Broken pipe"). 2-4 dedicated worker sessions is the sweet spot.
MIN_WORKERS = 2
MAX_WORKERS = 4

# Per-chunk retry budget: a chunk is retried (with session recreation and
# exponential backoff) up to this many times before the download aborts.
MAX_CHUNK_RETRIES = 5

# Attempts to start one MTProto media session (initial pool or recreation).
MEDIA_SESSION_START_RETRIES = 3

# FloodWait handling: sleep the requested time, then retry the same offset.
MAX_FLOODWAIT_RETRIES = 8
MAX_FLOODWAIT_SLEEP = 600  # abort if Telegram demands a longer wait than this

# Transient transport/network errors that must NOT abort the download: the
# broken MTProto Session is safely stopped, recreated, and the exact same
# chunk offset is retried. (BrokenPipeError/ConnectionResetError are
# ConnectionError subclasses; asyncio.TimeoutError == TimeoutError on
# Python >= 3.11 but kept explicit for older interpreters.)
TRANSIENT_NET_ERRORS = (
    OSError,
    ConnectionError,
    BrokenPipeError,
    TimeoutError,
    asyncio.TimeoutError,
)


class TurboDownloader:
    """Downloads large Telegram media using parallel upload.GetFile workers.

    Every worker owns a dedicated MTProto media session. When a worker hits a
    transient transport error ("Connection lost", "[Errno 32] Broken pipe",
    timeouts), the broken session is safely stopped, a fresh one is started
    from the shared auth key, and the exact same chunk offset is retried with
    exponential backoff. The download aborts only when a single chunk exceeds
    MAX_CHUNK_RETRIES retries.
    """

    def __init__(self, client: Client, concurrency: int = MAX_WORKERS) -> None:
        self.client = client
        # Keep workers conservative (2-4): hammering a handful of media sockets
        # with more parallel invokes is what triggers the DC disconnects.
        self.concurrency = max(MIN_WORKERS, min(MAX_WORKERS, concurrency))

    @staticmethod
    async def _stop_media_session(session: Optional[Session]) -> None:
        """Best-effort stop of a (possibly broken) MTProto media session."""
        if session is None:
            return
        try:
            await session.stop()
        except Exception:
            pass

    async def _new_media_session(
        self, dc_id: int, auth_key: bytes, test_mode: bool
    ) -> Optional[Session]:
        """Start one media session, retrying transient failures.

        Returns the live Session, or None if it could not be started after
        MEDIA_SESSION_START_RETRIES attempts.
        """
        session: Optional[Session] = None
        for attempt in range(1, MEDIA_SESSION_START_RETRIES + 1):
            try:
                session = Session(self.client, dc_id, auth_key, test_mode, is_media=True)
                await session.start()
                return session
            except TRANSIENT_NET_ERRORS as exc:
                logger.warning(
                    "Media session start on DC %d failed (attempt %d/%d): %r",
                    dc_id,
                    attempt,
                    MEDIA_SESSION_START_RETRIES,
                    exc,
                )
                await self._stop_media_session(session)
                session = None
                await asyncio.sleep(min(8.0, 2.0 ** (attempt - 1)))
            except Exception:
                await self._stop_media_session(session)
                raise
        await self._stop_media_session(session)
        return None

    async def _get_media_auth(self, dc_id: int) -> Tuple[bytes, bool]:
        """Return (auth_key, test_mode) for dc_id, authorizing foreign DCs.

        For a DC other than the main one, a fresh auth key is created and the
        exported authorization is imported ONCE on a probe session; every
        media session sharing that auth key is then already authorized.
        """
        last_exc: Optional[BaseException] = None
        for attempt in range(1, MEDIA_SESSION_START_RETRIES + 1):
            try:
                main_dc_id = await self.client.storage.dc_id()
                test_mode = await self.client.storage.test_mode()
                if dc_id == main_dc_id:
                    auth_key = await self.client.storage.auth_key()
                    return auth_key, test_mode

                auth_key = await Auth(self.client, dc_id, test_mode).create()
                probe = await self._new_media_session(dc_id, auth_key, test_mode)
                if probe is None:
                    raise ConnectionError(f"Could not connect a media session to DC {dc_id}.")
                try:
                    exported = await self.client.invoke(
                        raw.functions.auth.ExportAuthorization(dc_id=dc_id)
                    )
                    await probe.invoke(
                        raw.functions.auth.ImportAuthorization(
                            id=exported.id,
                            bytes=exported.bytes,
                        )
                    )
                finally:
                    await self._stop_media_session(probe)
                return auth_key, test_mode
            except TRANSIENT_NET_ERRORS as exc:
                last_exc = exc
                logger.warning(
                    "Preparing media DC %d failed (attempt %d/%d): %r",
                    dc_id,
                    attempt,
                    MEDIA_SESSION_START_RETRIES,
                    exc,
                )
                await asyncio.sleep(min(8.0, 2.0 ** (attempt - 1)))
        raise ConnectionError(f"Could not prepare media DC {dc_id}: {last_exc!r}")

    @staticmethod
    def _extract_file_id_from_message(msg: Message) -> str:
        media = msg.video or msg.document
        if not media or not getattr(media, "file_id", None):
            raise RuntimeError("Could not locate downloadable video/document in message.")
        return media.file_id

    async def download(
        self,
        message: Message,
        dest_path: str,
        progress_cb: Optional[Callable[[int, int, float], Awaitable[None]]] = None,
    ) -> str:
        """Download a video/document from a Message to dest_path with retrying workers."""
        media = message.video or message.document
        if not media:
            raise ValueError("Message contains no video or document.")

        file_size: int = int(media.file_size or 0)
        if file_size <= 0:
            raise ValueError("File size is zero or unknown.")

        decoded = FileId.decode(media.file_id)
        dc_id = decoded.dc_id
        media_id = decoded.media_id
        access_hash = decoded.access_hash
        state = {
            "file_reference": decoded.file_reference,
            "ref_generation": 0,
            "downloaded": 0,
        }
        ref_lock = asyncio.Lock()

        Path(dest_path).parent.mkdir(parents=True, exist_ok=True)
        total_chunks = math.ceil(file_size / CHUNK_SIZE)
        worker_count = min(self.concurrency, max(1, total_chunks))

        # Outer loop: only a FileMigrate to another DC restarts the download.
        for _migrate_attempt in range(3):
            auth_key, test_mode = await self._get_media_auth(dc_id)

            # One dedicated session slot per worker. Workers recreate ONLY
            # their own slot when the session breaks, so recovery never
            # disturbs a peer worker's live session.
            live_sessions: List[Optional[Session]] = [None] * worker_count
            for idx in range(worker_count):
                live_sessions[idx] = await self._new_media_session(dc_id, auth_key, test_mode)
            if all(s is None for s in live_sessions):
                raise ConnectionError(f"No media session could be started on DC {dc_id}.")

            fd = os.open(dest_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
            queue: asyncio.Queue[int] = asyncio.Queue()
            for idx in range(total_chunks):
                queue.put_nowait(idx * CHUNK_SIZE)

            start_ts = time.monotonic()
            last_report = 0.0
            report_lock = asyncio.Lock()
            migrate_target: Optional[int] = None
            fatal_error: Optional[BaseException] = None

            async def refresh_reference(seen_gen: int) -> None:
                async with ref_lock:
                    if state["ref_generation"] != seen_gen:
                        return
                    fresh_msg = await self.client.get_messages(message.chat.id, message.id)
                    fresh_fid = self._extract_file_id_from_message(fresh_msg)
                    fresh_decoded = FileId.decode(fresh_fid)
                    state["file_reference"] = fresh_decoded.file_reference
                    state["ref_generation"] += 1
                    logger.info("Refreshed expired FILE_REFERENCE (gen=%d)", state["ref_generation"])

            async def worker(worker_idx: int) -> None:
                nonlocal last_report, migrate_target, fatal_error

                while True:
                    if fatal_error is not None or migrate_target is not None:
                        return
                    try:
                        offset = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    success = False
                    net_retries = 0   # transport errors + session-start failures + RPC errors
                    flood_retries = 0

                    while True:
                        if fatal_error is not None or migrate_target is not None:
                            break

                        # Ensure a live media session; recreate a broken one.
                        session = live_sessions[worker_idx]
                        if session is None or not session.is_connected:
                            logger.info(
                                "Worker %d: (re)starting media session on DC %d...",
                                worker_idx,
                                dc_id,
                            )
                            session = await self._new_media_session(dc_id, auth_key, test_mode)
                            live_sessions[worker_idx] = session
                            if session is None:
                                net_retries += 1
                                if net_retries > MAX_CHUNK_RETRIES:
                                    if fatal_error is None:
                                        fatal_error = ConnectionError(
                                            f"Worker {worker_idx}: media session could not "
                                            f"be re-established after {MAX_CHUNK_RETRIES} retries."
                                        )
                                    break
                                delay = min(16.0, 2.0 ** (net_retries - 1))
                                logger.warning(
                                    "Worker %d: session start failed; retry %d/%d in %.0fs",
                                    worker_idx,
                                    net_retries,
                                    MAX_CHUNK_RETRIES,
                                    delay,
                                )
                                await asyncio.sleep(delay)
                                continue

                        seen_gen = state["ref_generation"]
                        location = raw.types.InputDocumentFileLocation(
                            id=media_id,
                            access_hash=access_hash,
                            file_reference=state["file_reference"],
                            thumb_size="",
                        )
                        try:
                            res = await session.invoke(
                                raw.functions.upload.GetFile(
                                    location=location,
                                    offset=offset,
                                    limit=CHUNK_SIZE,
                                ),
                                retries=2,
                                timeout=30,
                            )
                            chunk_bytes: bytes = res.bytes
                            if chunk_bytes:
                                await asyncio.to_thread(os.pwrite, fd, chunk_bytes, offset)
                                state["downloaded"] += len(chunk_bytes)

                            if progress_cb:
                                now = time.monotonic()
                                if now - last_report >= 4.0:
                                    async with report_lock:
                                        if now - last_report >= 4.0:
                                            last_report = now
                                            elapsed = max(0.1, now - start_ts)
                                            speed_mbs = (state["downloaded"] / (1024 * 1024)) / elapsed
                                            await progress_cb(state["downloaded"], file_size, speed_mbs)
                            success = True
                            break
                        except FileReferenceExpired:
                            await refresh_reference(seen_gen)
                        except FileMigrate as exc:
                            migrate_target = int(exc.value)
                            break
                        except FloodWait as exc:
                            # FloodWait is a rate limit, not a broken socket:
                            # wait the requested time and retry the SAME offset
                            # without burning the network retry budget.
                            flood_retries += 1
                            wait_sec = int(exc.value) + 1
                            if flood_retries > MAX_FLOODWAIT_RETRIES or wait_sec > MAX_FLOODWAIT_SLEEP:
                                if fatal_error is None:
                                    fatal_error = exc
                                break
                            logger.warning(
                                "Worker %d: Telegram FloodWait %ds at offset %d (retry %d/%d)",
                                worker_idx,
                                int(exc.value),
                                offset,
                                flood_retries,
                                MAX_FLOODWAIT_RETRIES,
                            )
                            await asyncio.sleep(wait_sec)
                        except TRANSIENT_NET_ERRORS as exc:
                            # Connection lost / Broken pipe / timeout: do NOT
                            # abort. Discard the broken session, recreate it,
                            # back off exponentially (1s, 2s, 4s, 8s, 16s) and
                            # retry the exact same chunk offset.
                            net_retries += 1
                            if net_retries > MAX_CHUNK_RETRIES:
                                if fatal_error is None:
                                    fatal_error = exc
                                break
                            delay = min(16.0, 2.0 ** (net_retries - 1))  # 1s, 2s, 4s, 8s, 16s
                            logger.warning(
                                "Worker %d: transient network error at offset %d: %r; "
                                "recreating media session (retry %d/%d in %.0fs)",
                                worker_idx,
                                offset,
                                exc,
                                net_retries,
                                MAX_CHUNK_RETRIES,
                                delay,
                            )
                            await self._stop_media_session(session)
                            live_sessions[worker_idx] = None  # recreated at loop top
                            await asyncio.sleep(delay)
                        except RPCError as exc:
                            # Protocol-level Telegram error (e.g. 500/503
                            # hiccups): the session itself is healthy, so keep
                            # it and retry the same offset with backoff.
                            net_retries += 1
                            if net_retries > MAX_CHUNK_RETRIES:
                                if fatal_error is None:
                                    fatal_error = exc
                                break
                            delay = min(16.0, 2.0 ** (net_retries - 1))
                            logger.warning(
                                "Worker %d: Telegram RPC error at offset %d: %r "
                                "(retry %d/%d in %.0fs)",
                                worker_idx,
                                offset,
                                exc,
                                net_retries,
                                MAX_CHUNK_RETRIES,
                                delay,
                            )
                            await asyncio.sleep(delay)
                        except Exception as exc:
                            # Anything else is unexpected: abort the download.
                            if fatal_error is None:
                                fatal_error = exc
                            break

                    queue.task_done()
                    if not success and migrate_target is None and fatal_error is None:
                        fatal_error = RuntimeError(f"Failed to download chunk at offset {offset}")
                        return

            try:
                tasks = [asyncio.create_task(worker(i)) for i in range(worker_count)]
                await asyncio.gather(*tasks)
            finally:
                os.close(fd)
                for s in live_sessions:
                    await self._stop_media_session(s)

            if migrate_target is not None:
                logger.info("Switching download DC from %d to %d", dc_id, migrate_target)
                dc_id = migrate_target
                state["downloaded"] = 0
                continue

            if fatal_error is not None:
                raise fatal_error

            if progress_cb:
                elapsed = max(0.1, time.monotonic() - start_ts)
                speed_mbs = (file_size / (1024 * 1024)) / elapsed
                await progress_cb(file_size, file_size, speed_mbs)

            return dest_path

        raise RuntimeError("Exceeded maximum DC migration attempts during download.")


# ---------------------------------------------------------------------------
# Per-job state
# ---------------------------------------------------------------------------
@dataclass
class JobState:
    job_id: str
    chat_id: int
    source_message_id: int
    filename: str
    file_size: int
    work_dir: str
    video_path: str
    media_info: MediaInfo
    status_message_id: int
    mode: Optional[str] = None  # "orig", "remux", "extsub", "emb"
    sub_source_path: Optional[str] = None
    sub_label: str = ""
    ass_path: Optional[str] = None
    events: Optional[List[DialogueEvent]] = None
    font_size: int = 48
    preview_msg_ids: List[int] = field(default_factory=list)
    awaiting_subtitle: bool = False
    busy: bool = False


# ---------------------------------------------------------------------------
# UI Builders (Minimalist, emoji-free, blockquote-free HTML: <b> and <code>)
# ---------------------------------------------------------------------------
def build_main_menu(job: JobState) -> Tuple[str, InlineKeyboardMarkup]:
    info = job.media_info
    encoder = "h264_nvenc (T4 GPU)" if has_nvenc_gpu() else "libx264 (CPU)"
    text = (
        f"<b>Video Ready</b>\n"
        f"File: <code>{esc(job.filename)}</code>\n"
        f"Size: <code>{format_size(job.file_size)}</code>\n"
        f"Resolution: <code>{info.width}x{info.height}</code> | Duration: <code>{format_duration(info.duration)}</code>\n"
        f"Codecs: <code>{esc(info.video_codec)} / {esc(info.audio_codec)}</code>\n"
        f"Encoder: <code>{encoder}</code>\n"
        f"Embedded Subtitles: <code>{len(info.subtitle_tracks)}</code>\n\n"
        f"Select an output mode below."
    )

    rows: List[List[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton("Upload Original (As-Is)", callback_data=f"mode:orig:{job.job_id}"),
            InlineKeyboardButton("Convert to MP4 (Fast Remux)", callback_data=f"mode:remux:{job.job_id}"),
        ],
        [
            InlineKeyboardButton("Add External Sub (.srt/.ass/.zip)", callback_data=f"mode:extsub:{job.job_id}"),
            InlineKeyboardButton("Cancel", callback_data=f"act:cancel:{job.job_id}"),
        ],
    ]

    # Dynamically list embedded subtitle tracks in 2-column rows
    track_buttons = [
        InlineKeyboardButton(
            track.label,
            callback_data=f"mode:emb:{job.job_id}:{track.sub_index}",
        )
        for track in info.subtitle_tracks
    ]
    for i in range(0, len(track_buttons), 2):
        rows.append(track_buttons[i : i + 2])

    return text, InlineKeyboardMarkup(rows)


def build_confirm_menu(job: JobState) -> Tuple[str, InlineKeyboardMarkup]:
    if job.mode == "orig":
        mode_name = "Upload Original (As-Is)"
        extra = "No re-encoding. Fastest turnaround."
    elif job.mode == "remux":
        mode_name = "Convert to MP4 (Fast Remux)"
        extra = "Video stream copy + AAC 192k + faststart."
    else:
        encoder = "h264_nvenc (T4 GPU)" if has_nvenc_gpu() else "libx264 (CPU)"
        mode_name = f"Burn Subtitles ({job.sub_label})"
        extra = (
            f"Font: <code>Noto Sans Sinhala</code> | Size: <code>{job.font_size}px</code>\n"
            f"Encoder: <code>{encoder}</code>"
        )

    text = (
        f"<b>Preview Ready</b>\n"
        f"File: <code>{esc(job.filename)}</code>\n"
        f"Mode: <code>{esc(mode_name)}</code>\n"
        f"{extra}\n\n"
        f"Review the 5 preview screenshots above, then proceed."
    )

    rows: List[List[InlineKeyboardButton]] = []
    if job.mode in ("extsub", "emb"):
        rows.append(
            [
                InlineKeyboardButton("-4", callback_data=f"font:-4:{job.job_id}"),
                InlineKeyboardButton("-2", callback_data=f"font:-2:{job.job_id}"),
            ]
        )
        rows.append(
            [
                InlineKeyboardButton("+2", callback_data=f"font:+2:{job.job_id}"),
                InlineKeyboardButton("+4", callback_data=f"font:+4:{job.job_id}"),
            ]
        )

    rows.append(
        [
            InlineKeyboardButton("Done & Start", callback_data=f"act:start:{job.job_id}"),
            InlineKeyboardButton("Back", callback_data=f"act:back:{job.job_id}"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton("Cancel", callback_data=f"act:cancel:{job.job_id}"),
        ]
    )
    return text, InlineKeyboardMarkup(rows)


# ---------------------------------------------------------------------------
# Bot Application
# ---------------------------------------------------------------------------
class TurboTVBot:
    def __init__(self, cfg: Dict[str, object]) -> None:
        self.cfg = cfg
        self.api_id: int = int(cfg["API_ID"])  # type: ignore[arg-type]
        self.api_hash: str = str(cfg["API_HASH"])
        self.bot_token: str = str(cfg["BOT_TOKEN"])
        self.owner_id: int = int(cfg["OWNER_ID"])  # type: ignore[arg-type]
        self.concurrency: int = int(cfg["CONCURRENCY"])  # type: ignore[arg-type]
        self.download_dir: str = str(cfg["DOWNLOAD_DIR"])
        self.fonts_dir: str = str(cfg["FONTS_DIR"])
        self.drive_folder: str = str(cfg["DRIVE_FOLDER_NAME"])

        Path(self.download_dir).mkdir(parents=True, exist_ok=True)
        self.fonts_dir = ensure_sinhala_fonts(self.fonts_dir)
        self.drive = DriveManager(folder_name=self.drive_folder)
        self.drive.ensure_folder()

        self.token_prefix = self.bot_token.split(":", 1)[0]
        self.jobs: Dict[str, JobState] = {}
        self.app: Optional[Client] = None
        self.downloader: Optional[TurboDownloader] = None

    def _is_owner(self, user_id: Optional[int]) -> bool:
        return user_id is not None and int(user_id) == self.owner_id

    async def _safe_edit(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        reply_markup: Optional[InlineKeyboardMarkup] = None,
    ) -> None:
        assert self.app is not None
        try:
            await self.app.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
        except MessageNotModified:
            pass
        except FloodWait as exc:
            await asyncio.sleep(int(exc.value) + 1)
        except Exception as exc:
            logger.debug("edit_message_text skipped: %s", exc)

    async def _delete_previews(self, job: JobState) -> None:
        assert self.app is not None
        if not job.preview_msg_ids:
            return
        try:
            await self.app.delete_messages(job.chat_id, job.preview_msg_ids)
        except Exception:
            pass
        job.preview_msg_ids.clear()

    def _cleanup_job(self, job: JobState) -> None:
        self.jobs.pop(job.job_id, None)
        try:
            shutil.rmtree(job.work_dir, ignore_errors=True)
        except Exception as exc:
            logger.warning("Cleanup warning for %s: %s", job.work_dir, exc)

    async def _send_previews_and_controls(self, job: JobState) -> None:
        assert self.app is not None
        await self._delete_previews(job)

        preview_dir = str(Path(job.work_dir) / "previews")
        shutil.rmtree(preview_dir, ignore_errors=True)

        use_ass = job.ass_path if job.mode in ("extsub", "emb") else None
        events = job.events if use_ass else None
        timestamps = select_preview_timestamps(events, job.media_info.duration, count=5, min_start=35.0)

        jpgs = await asyncio.to_thread(
            generate_preview_screenshots,
            job.video_path,
            timestamps,
            preview_dir,
            use_ass,
            self.fonts_dir,
        )

        if jpgs:
            media_group = [
                InputMediaPhoto(
                    media=path,
                    caption=(
                        f"Preview {i + 1}/{len(jpgs)} at {format_duration(timestamps[i])}"
                        if i == 0
                        else ""
                    ),
                )
                for i, path in enumerate(jpgs)
            ]
            sent_msgs = await self.app.send_media_group(job.chat_id, media_group)
            job.preview_msg_ids = [m.id for m in sent_msgs]

        text, markup = build_confirm_menu(job)
        # Re-send control card below the preview media group for easy tapping on mobile/TV
        try:
            await self.app.delete_messages(job.chat_id, job.status_message_id)
        except Exception:
            pass
        new_msg = await self.app.send_message(
            chat_id=job.chat_id,
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
            disable_web_page_preview=True,
        )
        job.status_message_id = new_msg.id

    async def _execute_job(self, job: JobState) -> None:
        assert self.app is not None
        job.busy = True
        try:
            await self._delete_previews(job)
            base_stem = Path(job.filename).stem
            output_path = job.video_path
            upload_name = job.filename
            encoder_used = "copy"

            # Privacy: the Drive file is stored under an unpredictable random
            # name; the original title is shown only in this private Telegram
            # chat and never sent to Google Drive.
            if job.mode == "orig":
                drive_ext = Path(job.filename).suffix or ".mp4"
            else:
                drive_ext = ".mp4"  # remux / extsub / emb outputs are always MP4
            drive_name = generate_random_filename(drive_ext)

            if job.mode == "remux":
                upload_name = f"{base_stem}.mp4"
                output_path = str(Path(job.work_dir) / upload_name)

                async def on_remux_progress(pct: float, elapsed: float) -> None:
                    await self._safe_edit(
                        job.chat_id,
                        job.status_message_id,
                        (
                            f"<b>Remuxing to MP4</b>\n"
                            f"File: <code>{esc(upload_name)}</code>\n"
                            f"Progress: <code>{pct:.1f}%</code> | Elapsed: <code>{format_duration(elapsed)}</code>"
                        ),
                    )

                await on_remux_progress(0.0, 0.0)
                await remux_to_mp4(job.video_path, output_path, job.media_info.duration, on_remux_progress)

            elif job.mode in ("extsub", "emb"):
                if not job.ass_path:
                    raise RuntimeError("Subtitle ASS file is missing.")
                upload_name = f"{base_stem}_sub.mp4"
                output_path = str(Path(job.work_dir) / upload_name)

                async def on_encode_progress(pct: float, elapsed: float) -> None:
                    enc_label = "h264_nvenc" if has_nvenc_gpu() else "libx264"
                    await self._safe_edit(
                        job.chat_id,
                        job.status_message_id,
                        (
                            f"<b>Burning Subtitles</b>\n"
                            f"File: <code>{esc(upload_name)}</code>\n"
                            f"Encoder: <code>{enc_label}</code> | Font: <code>{job.font_size}px</code>\n"
                            f"Progress: <code>{pct:.1f}%</code> | Elapsed: <code>{format_duration(elapsed)}</code>"
                        ),
                    )

                await on_encode_progress(0.0, 0.0)
                output_path, encoder_used = await burn_subtitles_to_mp4(
                    input_path=job.video_path,
                    ass_path=job.ass_path,
                    output_path=output_path,
                    duration=job.media_info.duration,
                    fonts_dir=self.fonts_dir,
                    progress_cb=on_encode_progress,
                )

            # Upload to Google Drive with throttled progress updates
            await self._safe_edit(
                job.chat_id,
                job.status_message_id,
                (
                    f"<b>Uploading to Google Drive</b>\n"
                    f"File: <code>{esc(upload_name)}</code>\n"
                    f"Progress: <code>0.0%</code>"
                ),
            )

            loop = asyncio.get_running_loop()
            upload_start = time.monotonic()
            last_up_report = [0.0]

            def on_upload_progress(done_bytes: int, total_bytes: int) -> None:
                now = time.monotonic()
                if done_bytes < total_bytes and (now - last_up_report[0] < 4.0):
                    return
                last_up_report[0] = now
                pct = (done_bytes / total_bytes * 100.0) if total_bytes > 0 else 100.0
                speed = (done_bytes / (1024 * 1024)) / max(0.1, now - upload_start)
                text = (
                    f"<b>Uploading to Google Drive</b>\n"
                    f"File: <code>{esc(upload_name)}</code>\n"
                    f"Progress: <code>{pct:.1f}%</code> "
                    f"(<code>{format_size(done_bytes)} / {format_size(total_bytes)}</code>)\n"
                    f"Speed: <code>{speed:.2f} MB/s</code>"
                )
                asyncio.run_coroutine_threadsafe(
                    self._safe_edit(job.chat_id, job.status_message_id, text),
                    loop,
                )

            result = await asyncio.to_thread(
                self.drive.upload_video,
                output_path,
                drive_name,
                on_upload_progress,
            )

            final_text = (
                f"<b>Upload Complete</b>\n"
                f"Original: <code>{esc(job.filename)}</code>\n"
                f"Drive File: <code>{esc(result['name'])}</code>\n"
                f"Size: <code>{format_size(result['size'])}</code> | Mode: <code>{esc(encoder_used)}</code>\n\n"
                f"<b>TV Fullscreen Link</b>\n"
                f"{result['preview_url']}\n\n"
                f"<b>Drive View Link</b>\n"
                f"{result['view_url']}"
            )
            await self._safe_edit(job.chat_id, job.status_message_id, final_text)

        except Exception as exc:
            logger.exception("Job %s failed", job.job_id)
            await self._safe_edit(
                job.chat_id,
                job.status_message_id,
                f"<b>Job Failed</b>\nError: <code>{esc(exc)}</code>",
            )
        finally:
            self._cleanup_job(job)

    def _register_handlers(self, app: Client) -> None:
        @app.on_message(filters.command("start") & filters.private)
        async def cmd_start(_client: Client, message: Message) -> None:
            if not self._is_owner(message.from_user.id if message.from_user else None):
                return
            encoder = "h264_nvenc (T4 GPU)" if has_nvenc_gpu() else "libx264 (CPU)"
            await message.reply_text(
                (
                    f"<b>Turbo TV Streamer</b>\n"
                    f"Status: <code>Online</code>\n"
                    f"Downloader: <code>{self.concurrency}x Pipelined MTProto</code>\n"
                    f"Encoder: <code>{encoder}</code>\n"
                    f"Drive Folder: <code>{esc(self.drive_folder)}</code>\n\n"
                    f"Send or forward any video file to begin.\n"
                    f"Commands: <code>/list</code>, <code>/clean</code>"
                ),
                parse_mode=ParseMode.HTML,
            )

        @app.on_message(filters.command("list") & filters.private)
        async def cmd_list(_client: Client, message: Message) -> None:
            if not self._is_owner(message.from_user.id if message.from_user else None):
                return
            status = await message.reply_text("<b>Loading Drive Folder...</b>", parse_mode=ParseMode.HTML)
            try:
                items = await asyncio.to_thread(self.drive.list_videos)
            except Exception as exc:
                await self._safe_edit(
                    status.chat.id,
                    status.id,
                    f"<b>Drive Error</b>\n<code>{esc(exc)}</code>",
                )
                return

            if not items:
                await self._safe_edit(
                    status.chat.id,
                    status.id,
                    f"<b>{esc(self.drive_folder)}</b>\nFolder is empty.",
                )
                return

            total_bytes = sum(i["size"] for i in items)
            lines = [
                f"<b>{esc(self.drive_folder)}</b>",
                f"Files: <code>{len(items)}</code> | Total: <code>{format_size(total_bytes)}</code>\n",
            ]
            for idx, item in enumerate(items[:25], start=1):
                lines.append(
                    f"{idx}. <code>{esc(item['name'])}</code> (<code>{format_size(item['size'])}</code>)\n"
                    f"ID: <code>{esc(item['id'])}</code>\n"
                    f"{item['preview_url']}"
                )
            if len(items) > 25:
                lines.append(f"\nShowing latest 25 of {len(items)} files.")

            await self._safe_edit(status.chat.id, status.id, "\n".join(lines))

        @app.on_message(filters.command("clean") & filters.private)
        async def cmd_clean(_client: Client, message: Message) -> None:
            if not self._is_owner(message.from_user.id if message.from_user else None):
                return
            try:
                items = await asyncio.to_thread(self.drive.list_videos)
            except Exception as exc:
                await message.reply_text(
                    f"<b>Drive Error</b>\n<code>{esc(exc)}</code>",
                    parse_mode=ParseMode.HTML,
                )
                return

            if not items:
                await message.reply_text(
                    f"<b>{esc(self.drive_folder)}</b>\nNo videos to delete.",
                    parse_mode=ParseMode.HTML,
                )
                return

            total_bytes = sum(i["size"] for i in items)
            markup = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("Confirm Clean", callback_data="clean:confirm"),
                        InlineKeyboardButton("Cancel", callback_data="clean:cancel"),
                    ]
                ]
            )
            await message.reply_text(
                (
                    f"<b>Clean Drive Folder</b>\n"
                    f"Files to delete: <code>{len(items)}</code> (<code>{format_size(total_bytes)}</code>)\n"
                    f"Saved bot session file will be preserved."
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=markup,
            )

        @app.on_message((filters.video | filters.document) & filters.private)
        async def on_media(_client: Client, message: Message) -> None:
            if not self._is_owner(message.from_user.id if message.from_user else None):
                return

            doc = message.document
            vid = message.video

            # Check if user is sending an external subtitle file for a waiting job
            waiting_job = next(
                (j for j in self.jobs.values() if j.chat_id == message.chat.id and j.awaiting_subtitle),
                None,
            )
            if waiting_job and doc:
                sub_name = safe_filename(doc.file_name or "subtitle.srt")
                ext = Path(sub_name).suffix.lower()
                if ext in SUPPORTED_SUB_EXTENSIONS or ext == ".zip":
                    await self._handle_external_subtitle(waiting_job, message, sub_name, ext)
                    return

            # Otherwise, treat as a new video upload
            media = vid or doc
            if not media:
                return
            raw_name = getattr(media, "file_name", None) or f"video_{message.id}.mp4"
            filename = safe_filename(raw_name)
            mime = (getattr(media, "mime_type", None) or "").lower()
            ext = Path(filename).suffix.lower()
            is_video = bool(vid) or mime.startswith("video/") or ext in {
                ".mp4", ".mkv", ".avi", ".mov", ".webm", ".m4v", ".ts", ".flv", ".wmv",
            }
            if not is_video:
                await message.reply_text(
                    "<b>Unsupported File</b>\nSend a video file (.mp4, .mkv, .avi, .mov, .webm).",
                    parse_mode=ParseMode.HTML,
                )
                return

            job_id = uuid.uuid4().hex[:8]
            work_dir = str(Path(self.download_dir) / job_id)
            Path(work_dir).mkdir(parents=True, exist_ok=True)
            video_path = str(Path(work_dir) / filename)

            status_msg = await message.reply_text(
                (
                    f"<b>Downloading Video</b>\n"
                    f"File: <code>{esc(filename)}</code>\n"
                    f"Size: <code>{format_size(int(media.file_size or 0))}</code>\n"
                    f"Progress: <code>0.0%</code>"
                ),
                parse_mode=ParseMode.HTML,
            )

            async def on_dl_progress(done: int, total: int, speed_mbs: float) -> None:
                pct = (done / total * 100.0) if total > 0 else 0.0
                await self._safe_edit(
                    status_msg.chat.id,
                    status_msg.id,
                    (
                        f"<b>Downloading Video</b>\n"
                        f"File: <code>{esc(filename)}</code>\n"
                        f"Progress: <code>{pct:.1f}%</code> "
                        f"(<code>{format_size(done)} / {format_size(total)}</code>)\n"
                        f"Speed: <code>{speed_mbs:.2f} MB/s</code>"
                    ),
                )

            try:
                assert self.downloader is not None
                await self.downloader.download(message, video_path, on_dl_progress)
                await self._safe_edit(
                    status_msg.chat.id,
                    status_msg.id,
                    f"<b>Probing Media</b>\nFile: <code>{esc(filename)}</code>",
                )
                media_info = await asyncio.to_thread(probe_media, video_path)
            except Exception as exc:
                logger.exception("Download or probe failed")
                shutil.rmtree(work_dir, ignore_errors=True)
                await self._safe_edit(
                    status_msg.chat.id,
                    status_msg.id,
                    f"<b>Download Failed</b>\nError: <code>{esc(exc)}</code>",
                )
                return

            job = JobState(
                job_id=job_id,
                chat_id=message.chat.id,
                source_message_id=message.id,
                filename=filename,
                file_size=int(media.file_size or Path(video_path).stat().st_size),
                work_dir=work_dir,
                video_path=video_path,
                media_info=media_info,
                status_message_id=status_msg.id,
                font_size=default_font_size(media_info.height),
            )
            self.jobs[job_id] = job
            text, markup = build_main_menu(job)
            await self._safe_edit(status_msg.chat.id, status_msg.id, text, markup)

        @app.on_callback_query()
        async def on_callback(_client: Client, cb: CallbackQuery) -> None:
            if not self._is_owner(cb.from_user.id if cb.from_user else None):
                await cb.answer("Unauthorized.", show_alert=True)
                return

            data = cb.data or ""
            parts = data.split(":")

            # Handle /clean confirmation callbacks
            if parts[0] == "clean":
                await cb.answer()
                if len(parts) >= 2 and parts[1] == "confirm":
                    await self._safe_edit(
                        cb.message.chat.id,
                        cb.message.id,
                        "<b>Cleaning Drive Folder...</b>",
                    )
                    try:
                        count, freed = await asyncio.to_thread(self.drive.clean_videos)
                        await self._safe_edit(
                            cb.message.chat.id,
                            cb.message.id,
                            (
                                f"<b>Drive Cleaned</b>\n"
                                f"Deleted: <code>{count}</code> files | Freed: <code>{format_size(freed)}</code>"
                            ),
                        )
                    except Exception as exc:
                        await self._safe_edit(
                            cb.message.chat.id,
                            cb.message.id,
                            f"<b>Clean Failed</b>\nError: <code>{esc(exc)}</code>",
                        )
                else:
                    await self._safe_edit(cb.message.chat.id, cb.message.id, "<b>Clean Cancelled</b>")
                return

            if len(parts) < 3:
                await cb.answer("Invalid action.")
                return

            action_group, action_val, job_id = parts[0], parts[1], parts[2]
            job = self.jobs.get(job_id)
            if not job:
                await cb.answer("This job has expired or completed.", show_alert=True)
                return
            if job.busy:
                await cb.answer("Job is currently processing. Please wait.")
                return

            if action_group == "act":
                if action_val == "cancel":
                    await cb.answer("Cancelled.")
                    await self._delete_previews(job)
                    await self._safe_edit(
                        job.chat_id,
                        job.status_message_id,
                        f"<b>Job Cancelled</b>\nFile: <code>{esc(job.filename)}</code>",
                    )
                    self._cleanup_job(job)
                    return

                if action_val == "back":
                    await cb.answer("Returning to menu.")
                    job.awaiting_subtitle = False
                    job.mode = None
                    await self._delete_previews(job)
                    text, markup = build_main_menu(job)
                    await self._safe_edit(job.chat_id, job.status_message_id, text, markup)
                    return

                if action_val == "start":
                    await cb.answer("Starting job.")
                    asyncio.create_task(self._execute_job(job))
                    return

            if action_group == "mode":
                if action_val in ("orig", "remux"):
                    await cb.answer("Generating previews...")
                    job.busy = True
                    try:
                        job.mode = action_val
                        job.awaiting_subtitle = False
                        await self._safe_edit(
                            job.chat_id,
                            job.status_message_id,
                            "<b>Generating 5 Preview Screenshots...</b>",
                        )
                        await self._send_previews_and_controls(job)
                    finally:
                        job.busy = False
                    return

                if action_val == "extsub":
                    await cb.answer("Send your subtitle file.")
                    job.mode = "extsub"
                    job.awaiting_subtitle = True
                    markup = InlineKeyboardMarkup(
                        [
                            [
                                InlineKeyboardButton("Back", callback_data=f"act:back:{job.job_id}"),
                                InlineKeyboardButton("Cancel", callback_data=f"act:cancel:{job.job_id}"),
                            ]
                        ]
                    )
                    await self._safe_edit(
                        job.chat_id,
                        job.status_message_id,
                        (
                            f"<b>Waiting for Subtitle File</b>\n"
                            f"Send a <code>.srt</code>, <code>.ass</code>, <code>.ssa</code>, "
                            f"<code>.vtt</code>, or <code>.zip</code> file for:\n"
                            f"<code>{esc(job.filename)}</code>"
                        ),
                        markup,
                    )
                    return

                if action_val == "emb" and len(parts) >= 4:
                    sub_index = int(parts[3])
                    track = next(
                        (t for t in job.media_info.subtitle_tracks if t.sub_index == sub_index),
                        None,
                    )
                    if not track:
                        await cb.answer("Subtitle track not found.", show_alert=True)
                        return
                    if not track.is_text:
                        await cb.answer(
                            f"Track #{sub_index + 1} ({track.codec_name}) is image-based (PGS/VOBSUB) "
                            "and cannot be converted to ASS text. Please upload an external .srt/.ass/.zip.",
                            show_alert=True,
                        )
                        return

                    await cb.answer("Extracting subtitle and generating previews...")
                    job.busy = True
                    try:
                        job.mode = "emb"
                        job.awaiting_subtitle = False
                        job.sub_label = track.label
                        await self._safe_edit(
                            job.chat_id,
                            job.status_message_id,
                            f"<b>Extracting {esc(track.label)} & Generating Previews...</b>",
                        )
                        sub_dir = str(Path(job.work_dir) / "subs")
                        Path(sub_dir).mkdir(parents=True, exist_ok=True)
                        raw_sub = await asyncio.to_thread(
                            extract_embedded_subtitle,
                            job.video_path,
                            sub_index,
                            sub_dir,
                        )
                        job.sub_source_path = raw_sub
                        ass_out = str(Path(sub_dir) / "selected_sub.ass")
                        ass_path, events = await asyncio.to_thread(
                            convert_to_clean_ass,
                            raw_sub,
                            ass_out,
                            job.media_info.width,
                            job.media_info.height,
                            job.font_size,
                        )
                        job.ass_path = ass_path
                        job.events = events
                        await self._send_previews_and_controls(job)
                    except Exception as exc:
                        logger.exception("Embedded subtitle processing failed")
                        text, markup = build_main_menu(job)
                        await self._safe_edit(
                            job.chat_id,
                            job.status_message_id,
                            f"<b>Subtitle Error</b>\n<code>{esc(exc)}</code>\n\n{text}",
                            markup,
                        )
                    finally:
                        job.busy = False
                    return

            if action_group == "font":
                delta = int(action_val)
                if not job.sub_source_path:
                    await cb.answer("No subtitle loaded.", show_alert=True)
                    return
                new_size = max(16, min(110, job.font_size + delta))
                if new_size == job.font_size:
                    await cb.answer("Font size limit reached.")
                    return

                await cb.answer(f"Updating font size to {new_size}px...")
                job.busy = True
                try:
                    job.font_size = new_size
                    await self._safe_edit(
                        job.chat_id,
                        job.status_message_id,
                        f"<b>Re-rendering 5 Previews at {new_size}px...</b>",
                    )
                    ass_out = str(Path(job.work_dir) / "subs" / "selected_sub.ass")
                    ass_path, events = await asyncio.to_thread(
                        convert_to_clean_ass,
                        job.sub_source_path,
                        ass_out,
                        job.media_info.width,
                        job.media_info.height,
                        job.font_size,
                    )
                    job.ass_path = ass_path
                    job.events = events
                    await self._send_previews_and_controls(job)
                except Exception as exc:
                    logger.exception("Font resize failed")
                    await self._safe_edit(
                        job.chat_id,
                        job.status_message_id,
                        f"<b>Preview Update Failed</b>\n<code>{esc(exc)}</code>",
                    )
                finally:
                    job.busy = False
                return

            await cb.answer()

    async def _handle_external_subtitle(
        self,
        job: JobState,
        message: Message,
        sub_name: str,
        ext: str,
    ) -> None:
        assert self.app is not None
        if job.busy:
            return
        job.busy = True
        job.awaiting_subtitle = False
        try:
            await self._safe_edit(
                job.chat_id,
                job.status_message_id,
                f"<b>Processing Subtitle</b>\nFile: <code>{esc(sub_name)}</code>",
            )
            sub_dir = str(Path(job.work_dir) / "subs")
            Path(sub_dir).mkdir(parents=True, exist_ok=True)
            downloaded = await self.app.download_media(
                message,
                file_name=str(Path(sub_dir) / sub_name),
            )
            if not downloaded:
                raise RuntimeError("Failed to download subtitle file from Telegram.")

            if ext == ".zip":
                sub_source = await asyncio.to_thread(extract_subtitle_from_zip, downloaded, sub_dir)
            else:
                sub_source = downloaded

            job.sub_source_path = sub_source
            job.sub_label = sub_name
            ass_out = str(Path(sub_dir) / "selected_sub.ass")
            ass_path, events = await asyncio.to_thread(
                convert_to_clean_ass,
                sub_source,
                ass_out,
                job.media_info.width,
                job.media_info.height,
                job.font_size,
            )
            job.ass_path = ass_path
            job.events = events
            await self._send_previews_and_controls(job)
        except Exception as exc:
            logger.exception("External subtitle failed")
            job.awaiting_subtitle = True
            markup = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("Back", callback_data=f"act:back:{job.job_id}"),
                        InlineKeyboardButton("Cancel", callback_data=f"act:cancel:{job.job_id}"),
                    ]
                ]
            )
            await self._safe_edit(
                job.chat_id,
                job.status_message_id,
                (
                    f"<b>Subtitle Error</b>\n"
                    f"<code>{esc(exc)}</code>\n\n"
                    f"Send another <code>.srt</code>, <code>.ass</code>, <code>.ssa</code>, "
                    f"<code>.vtt</code>, or <code>.zip</code> file."
                ),
                markup,
            )
        finally:
            job.busy = False

    async def _start_client_with_floodwait(self, client: Client) -> None:
        """Start Pyrogram client with automatic FloodWait countdown retry loop."""
        while True:
            try:
                await client.start()
                return
            except FloodWait as exc:
                wait_sec = int(exc.value) + 2
                logger.warning("Startup FloodWait detected: sleeping %d seconds...", wait_sec)
                remaining = wait_sec
                while remaining > 0:
                    step = min(10, remaining)
                    logger.info("FloodWait countdown: %ds remaining", remaining)
                    await asyncio.sleep(step)
                    remaining -= step

    async def run(self) -> None:
        saved_session = await asyncio.to_thread(self.drive.load_session_string, self.token_prefix)
        used_saved = False

        if saved_session:
            logger.info("Loaded persisted bot session string from Google Drive.")
            client = Client(
                name="turbo_tv_bot",
                api_id=self.api_id,
                api_hash=self.api_hash,
                session_string=saved_session,
                in_memory=True,
                parse_mode=ParseMode.HTML,
            )
            try:
                self._register_handlers(client)
                await self._start_client_with_floodwait(client)
                used_saved = True
            except (AuthKeyUnregistered, SessionRevoked) as exc:
                logger.warning("Saved session invalid (%s); falling back to bot_token login.", exc)
                try:
                    await client.stop()
                except Exception:
                    pass
                saved_session = None

        if not used_saved:
            logger.info("Performing initial bot_token login (will persist session to Drive)...")
            client = Client(
                name="turbo_tv_bot",
                api_id=self.api_id,
                api_hash=self.api_hash,
                bot_token=self.bot_token,
                in_memory=True,
                parse_mode=ParseMode.HTML,
            )
            self._register_handlers(client)
            await self._start_client_with_floodwait(client)
            exported = await client.export_session_string()
            await asyncio.to_thread(self.drive.save_session_string, self.token_prefix, exported)
            logger.info("Saved bot session string to Google Drive (%s).", self.drive_folder)

        self.app = client
        self.downloader = TurboDownloader(client, concurrency=self.concurrency)

        me = await client.get_me()
        logger.info("Turbo TV Streamer running as @%s (id=%s)", me.username, me.id)

        try:
            await asyncio.Event().wait()
        finally:
            await client.stop()


async def main() -> None:
    cfg = load_config()
    bot = TurboTVBot(cfg)
    await bot.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutting down Turbo TV Streamer.")
