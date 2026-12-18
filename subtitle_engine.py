"""Method A subtitle engine and FFmpeg media pipeline for Android TV streaming.

Strictly uses libass (`-vf "ass=...:fontsdir=..."`) with static hinted
Noto Sans Sinhala TTF fonts so HarfBuzz shapes Sinhala vowel signs (including
kombuva) accurately, never `-vf subtitles=`.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import subprocess
import time
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, List, Optional, Tuple

logger = logging.getLogger("turbo_tv.subtitles")

DEFAULT_FONTS_DIR = "/content/custom_fonts"
SINHALA_FONT_FAMILY = "Noto Sans Sinhala"

# Static hinted TTF mirrors for Noto Sans Sinhala (primary + CDN fallback).
# NOTE: the old notofonts/sinhala and google/fonts raw URLs now return HTTP
# 404. notofonts.github.io is the official release host for built Noto fonts
# and jsDelivr mirrors it; both are verified to serve the hinted TTFs.
FONT_DOWNLOAD_URLS = {
    "NotoSansSinhala-Regular.ttf": [
        "https://raw.githubusercontent.com/notofonts/notofonts.github.io/main/fonts/NotoSansSinhala/hinted/ttf/NotoSansSinhala-Regular.ttf",
        "https://cdn.jsdelivr.net/gh/notofonts/notofonts.github.io@main/fonts/NotoSansSinhala/hinted/ttf/NotoSansSinhala-Regular.ttf",
    ],
    "NotoSansSinhala-Bold.ttf": [
        "https://raw.githubusercontent.com/notofonts/notofonts.github.io/main/fonts/NotoSansSinhala/hinted/ttf/NotoSansSinhala-Bold.ttf",
        "https://cdn.jsdelivr.net/gh/notofonts/notofonts.github.io@main/fonts/NotoSansSinhala/hinted/ttf/NotoSansSinhala-Bold.ttf",
    ],
}

# Valid TTF magic headers; used to reject error pages saved as font files.
_TTF_MAGIC = (b"\x00\x01\x00\x00", b"true", b"OTTO")


def _is_valid_ttf(data: bytes) -> bool:
    """Return True when data looks like a real TTF (magic + sane size)."""
    return len(data) > 10_000 and data[:4] in _TTF_MAGIC

SUPPORTED_SUB_EXTENSIONS = {".srt", ".ass", ".ssa", ".vtt"}

TEXT_SUBTITLE_CODECS = {
    "subrip",
    "srt",
    "ass",
    "ssa",
    "webvtt",
    "mov_text",
    "text",
    "utf8",
    "sami",
    "jacosub",
    "microdvd",
    "mpl2",
    "realtext",
    "stl",
    "subviewer",
    "subviewer1",
    "vplayer",
}

IMAGE_SUBTITLE_CODECS = {
    "hdmv_pgs_subtitle",
    "pgssub",
    "dvd_subtitle",
    "dvdsub",
    "dvb_subtitle",
    "dvbsub",
    "xsub",
}


@dataclass
class SubtitleTrack:
    """Metadata for an embedded subtitle stream inside a container."""

    sub_index: int
    stream_index: int
    codec_name: str
    language: str
    title: str
    is_text: bool

    @property
    def label(self) -> str:
        parts = [f"Sub #{self.sub_index + 1}"]
        if self.language and self.language != "und":
            parts.append(f"[{self.language}]")
        if self.title:
            short_title = self.title[:18].strip()
            parts.append(short_title)
        if not self.is_text:
            parts.append("(Image/PGS)")
        return " ".join(parts)


@dataclass
class MediaInfo:
    """Probed video container metadata."""

    width: int
    height: int
    duration: float
    video_codec: str
    audio_codec: str
    subtitle_tracks: List[SubtitleTrack]


@dataclass
class DialogueEvent:
    """Normalized subtitle dialogue entry."""

    start: float
    end: float
    text: str


def ensure_sinhala_fonts(fonts_dir: str = DEFAULT_FONTS_DIR) -> str:
    """Ensure static hinted Noto Sans Sinhala TTF fonts exist and refresh fontconfig.

    Order of preference (avoids network access and HTTP 404 log spam whenever
    possible):
    1. Fonts already present in ``fonts_dir``.
    2. System-installed Noto Sinhala fonts copied into ``fonts_dir`` (the
       Debian/Ubuntu ``fonts-noto-core`` package installed by colab_run.ipynb
       provides them in Colab).
    3. Download from the official notofonts release mirrors (raw.githubusercontent
       + jsDelivr CDN). Individual mirror failures are logged at DEBUG level;
       only a total failure for a font logs a single warning.
    """
    target = Path(fonts_dir)
    target.mkdir(parents=True, exist_ok=True)
    changed = False

    system_roots = (
        "/usr/share/fonts/truetype/noto",
        "/usr/share/fonts",
        "/usr/local/share/fonts",
    )

    for filename, urls in FONT_DOWNLOAD_URLS.items():
        dest = target / filename
        if dest.is_file() and _is_valid_ttf(dest.read_bytes()):
            continue

        # 1) Copy from the system Noto installation when available (offline).
        fetched = False
        for sys_root in system_roots:
            root = Path(sys_root)
            if not root.exists():
                continue
            matches = [m for m in root.rglob(filename) if m.is_file()]
            if not matches:
                continue
            try:
                data = matches[0].read_bytes()
                if _is_valid_ttf(data):
                    dest.write_bytes(data)
                    changed = True
                    logger.info("Copied system font %s to %s", matches[0], dest)
                    fetched = True
                    break
                logger.debug("System font %s is not a valid TTF; skipping", matches[0])
            except OSError as exc:
                logger.debug("System font %s unusable: %s", matches[0], exc)

        # 2) Download from official mirrors only if the system has nothing.
        if not fetched:
            data: Optional[bytes] = None
            for url in urls:
                try:
                    req = urllib.request.Request(url, headers={"User-Agent": "turbo-tv-streamer/1.0"})
                    with urllib.request.urlopen(req, timeout=30) as resp:
                        body = resp.read()
                    if _is_valid_ttf(body):
                        data = body
                        break
                    logger.debug(
                        "Font mirror %s returned invalid content (%d bytes)", url, len(body)
                    )
                except Exception as exc:
                    # A 404/connection error from one mirror is expected and
                    # retried on the next mirror; keep it quiet at DEBUG level
                    # so logs are not spammed with HTTP 404 warnings.
                    logger.debug("Font mirror %s failed: %s", url, exc)
            if data is not None:
                dest.write_bytes(data)
                changed = True
                logger.info("Downloaded font %s (%d bytes)", filename, len(data))
            else:
                logger.warning(
                    "Font %s was not found on the system or in any mirror; "
                    "Sinhala burn-in may fall back to a substitute font. "
                    "Install fonts-noto-core or check network access.",
                    filename,
                )

    if changed or not (target / ".fc_cached").exists():
        try:
            subprocess.run(["fc-cache", "-f", str(target)], check=False, capture_output=True, timeout=30)
            subprocess.run(["fc-cache", "-f"], check=False, capture_output=True, timeout=30)
            (target / ".fc_cached").write_text("ok", encoding="utf-8")
        except Exception as exc:
            logger.warning("fc-cache refresh warning: %s", exc)

    return str(target)


def has_nvenc_gpu() -> bool:
    """Detect whether an NVIDIA GPU (Colab T4) and h264_nvenc encoder are available."""
    if not os.path.exists("/dev/nvidia0"):
        return False
    try:
        res = subprocess.run(
            ["ffmpeg", "-hide_banner", "-encoders"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        return "h264_nvenc" in res.stdout
    except Exception:
        return False


def escape_ffmpeg_filter_path(path: str) -> str:
    """Escape a filesystem path for safe use inside FFmpeg filtergraph arguments."""
    escaped = str(path).replace("\\", "\\\\")
    escaped = escaped.replace(":", "\\:")
    escaped = escaped.replace("'", "\\'")
    escaped = escaped.replace("[", "\\[").replace("]", "\\]")
    escaped = escaped.replace(",", "\\,")
    return escaped


def probe_media(video_path: str) -> MediaInfo:
    """Run ffprobe on a video file and extract resolution, duration, codecs, and subtitle tracks."""
    cmd = [
        "ffprobe",
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(video_path),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=60)
    data = json.loads(res.stdout)

    width = 1920
    height = 1080
    video_codec = "unknown"
    audio_codec = "unknown"
    subtitle_tracks: List[SubtitleTrack] = []
    sub_idx = 0

    for stream in data.get("streams", []):
        codec_type = stream.get("codec_type")
        codec_name = (stream.get("codec_name") or "unknown").lower()
        tags = stream.get("tags") or {}

        if codec_type == "video" and video_codec == "unknown":
            width = int(stream.get("width") or 1920)
            height = int(stream.get("height") or 1080)
            video_codec = codec_name
        elif codec_type == "audio" and audio_codec == "unknown":
            audio_codec = codec_name
        elif codec_type == "subtitle":
            lang = (tags.get("language") or tags.get("LANGUAGE") or "und").strip()
            title = (tags.get("title") or tags.get("TITLE") or "").strip()
            is_text = codec_name in TEXT_SUBTITLE_CODECS and codec_name not in IMAGE_SUBTITLE_CODECS
            subtitle_tracks.append(
                SubtitleTrack(
                    sub_index=sub_idx,
                    stream_index=int(stream.get("index", 0)),
                    codec_name=codec_name,
                    language=lang,
                    title=title,
                    is_text=is_text,
                )
            )
            sub_idx += 1

    fmt_duration = data.get("format", {}).get("duration")
    try:
        duration = float(fmt_duration) if fmt_duration else 0.0
    except (TypeError, ValueError):
        duration = 0.0

    return MediaInfo(
        width=width,
        height=height,
        duration=duration,
        video_codec=video_codec,
        audio_codec=audio_codec,
        subtitle_tracks=subtitle_tracks,
    )


def default_font_size(video_height: int) -> int:
    """Compute a readable default ASS font size proportional to video height."""
    # ~54px for 1080p, ~36px for 720p, clamped to sensible TV bounds
    return max(24, min(72, int(round(video_height * 0.05))))


def extract_subtitle_from_zip(zip_path: str, dest_dir: str) -> str:
    """Safely extract the first supported subtitle file from a .zip archive."""
    dest = Path(dest_dir)
    dest.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path, "r") as zf:
        candidates = []
        for info in zf.infolist():
            if info.is_dir():
                continue
            name = info.filename
            if "__MACOSX" in name or Path(name).name.startswith("."):
                continue
            ext = Path(name).suffix.lower()
            if ext in SUPPORTED_SUB_EXTENSIONS:
                candidates.append(info)

        if not candidates:
            raise ValueError("No .srt, .ass, .ssa, or .vtt subtitle file found inside the archive.")

        # Prefer .srt or .ass over .vtt/.ssa
        priority = {".ass": 0, ".srt": 1, ".ssa": 2, ".vtt": 3}
        candidates.sort(key=lambda item: priority.get(Path(item.filename).suffix.lower(), 99))
        chosen = candidates[0]

        safe_name = f"extracted_sub{Path(chosen.filename).suffix.lower()}"
        out_path = dest / safe_name
        with zf.open(chosen, "r") as src, open(out_path, "wb") as dst:
            shutil.copyfileobj(src, dst)

        return str(out_path)


def extract_embedded_subtitle(video_path: str, sub_index: int, out_dir: str) -> str:
    """Extract a text-based embedded subtitle track (0:s:<idx>) from a container to .srt."""
    out_path = str(Path(out_dir) / f"embedded_sub_{sub_index}.srt")
    cmd = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-i",
        str(video_path),
        "-map",
        f"0:s:{sub_index}",
        "-c:s",
        "srt",
        out_path,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=False)
    if res.returncode != 0 or not Path(out_path).is_file() or Path(out_path).stat().st_size == 0:
        raise RuntimeError(
            f"Failed to extract subtitle track #{sub_index + 1}: {res.stderr.strip() or 'empty output'}"
        )
    return out_path


def read_subtitle_text(path: str) -> str:
    """Read subtitle file bytes and decode cleanly to UTF-8 text."""
    raw = Path(path).read_bytes()
    for encoding in ("utf-8-sig", "utf-16", "utf-8", "cp1252", "latin-1"):
        try:
            text = raw.decode(encoding)
            return text.replace("\r\n", "\n").replace("\r", "\n")
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")


_HTML_TAG_RE = re.compile(r"<[^>]+>")
_ASS_OVERRIDE_RE = re.compile(r"\{[^}]*\}")
_SRT_TIME_RE = re.compile(
    r"(?:(\d{1,2}):)?(\d{2}):(\d{2})[,.](\d{1,3})\s*-->\s*(?:(\d{1,2}):)?(\d{2}):(\d{2})[,.](\d{1,3})"
)
_ASS_TIME_RE = re.compile(r"(\d+):(\d{2}):(\d{2})[.](\d{1,3})")


def _to_seconds(h: Optional[str], m: str, s: str, ms: str) -> float:
    hours = int(h) if h else 0
    millis = int(ms.ljust(3, "0")[:3])
    return hours * 3600 + int(m) * 60 + int(s) + millis / 1000.0


def _ass_time_to_seconds(ts: str) -> Optional[float]:
    m = _ASS_TIME_RE.match(ts.strip())
    if not m:
        return None
    hours, mins, secs, frac = m.groups()
    frac_val = int(frac) / (10 ** len(frac))
    return int(hours) * 3600 + int(mins) * 60 + int(secs) + frac_val


def _format_ass_time(seconds: float) -> str:
    total_cs = max(0, int(round(seconds * 100)))
    cs = total_cs % 100
    total_s = total_cs // 100
    s = total_s % 60
    total_m = total_s // 60
    m = total_m % 60
    h = total_m // 60
    return f"{h}:{m:02d}:{s:02d}.{cs:02d}"


def _clean_dialogue_text(text: str) -> str:
    """Strip HTML and ASS override tags and normalize line breaks for ASS Dialogue lines."""
    cleaned = _ASS_OVERRIDE_RE.sub("", text)
    cleaned = _HTML_TAG_RE.sub("", cleaned)
    cleaned = cleaned.replace("\\n", "\n").replace("\\N", "\n")
    lines = [line.strip() for line in cleaned.split("\n") if line.strip()]
    return "\\N".join(lines)


def _parse_srt_or_vtt(content: str) -> List[DialogueEvent]:
    events: List[DialogueEvent] = []
    blocks = re.split(r"\n{2,}", content.strip())
    for block in blocks:
        lines = [ln.strip() for ln in block.split("\n") if ln.strip()]
        if not lines:
            continue
        if lines[0].upper().startswith(("WEBVTT", "NOTE", "STYLE", "REGION")):
            continue

        time_idx = -1
        match = None
        for i, line in enumerate(lines):
            m = _SRT_TIME_RE.search(line)
            if m:
                time_idx = i
                match = m
                break
        if match is None or time_idx == -1:
            continue

        start = _to_seconds(match.group(1), match.group(2), match.group(3), match.group(4))
        end = _to_seconds(match.group(5), match.group(6), match.group(7), match.group(8))
        if end <= start:
            end = start + 1.5

        body = "\n".join(lines[time_idx + 1 :])
        clean_text = _clean_dialogue_text(body)
        if clean_text:
            events.append(DialogueEvent(start=start, end=end, text=clean_text))

    return events


def _parse_ass_or_ssa(content: str) -> List[DialogueEvent]:
    events: List[DialogueEvent] = []
    in_events = False
    fields: List[str] = []

    for raw_line in content.split("\n"):
        line = raw_line.strip()
        if not line or line.startswith(";"):
            continue
        if line.startswith("[") and line.endswith("]"):
            in_events = line.lower() == "[events]"
            continue
        if not in_events:
            continue

        if line.lower().startswith("format:"):
            fields = [f.strip().lower() for f in line.split(":", 1)[1].split(",")]
            continue

        if line.lower().startswith("dialogue:"):
            payload = line.split(":", 1)[1].lstrip()
            if not fields:
                fields = [
                    "layer",
                    "start",
                    "end",
                    "style",
                    "name",
                    "marginl",
                    "marginr",
                    "marginv",
                    "effect",
                    "text",
                ]
            parts = payload.split(",", len(fields) - 1)
            if len(parts) < len(fields):
                continue
            row = dict(zip(fields, parts))
            start = _ass_time_to_seconds(row.get("start", ""))
            end = _ass_time_to_seconds(row.get("end", ""))
            if start is None or end is None:
                continue
            if end <= start:
                end = start + 1.5
            clean_text = _clean_dialogue_text(row.get("text", ""))
            if clean_text:
                events.append(DialogueEvent(start=start, end=end, text=clean_text))

    return events


def parse_subtitle_file(sub_path: str) -> List[DialogueEvent]:
    """Parse .srt, .vtt, .ass, or .ssa into normalized DialogueEvent objects."""
    content = read_subtitle_text(sub_path)
    ext = Path(sub_path).suffix.lower()

    if ext in (".ass", ".ssa") or "[Events]" in content:
        events = _parse_ass_or_ssa(content)
        if events:
            return events

    events = _parse_srt_or_vtt(content)
    if not events:
        raise ValueError("Subtitle file contains no readable dialogue timestamps.")
    events.sort(key=lambda e: e.start)
    return events


def convert_to_clean_ass(
    sub_path: str,
    out_ass_path: str,
    video_width: int,
    video_height: int,
    font_size: Optional[int] = None,
    font_name: str = SINHALA_FONT_FAMILY,
) -> Tuple[str, List[DialogueEvent]]:
    """Convert any supported subtitle file into a clean UTF-8 ASS v4+ file.

    PlayResX and PlayResY match the probed video resolution so font sizing,
    outline thickness, and bottom margin remain consistent across 720p/1080p.
    """
    events = parse_subtitle_file(sub_path)
    size = font_size if font_size is not None else default_font_size(video_height)
    size = max(16, min(110, int(size)))

    # Proportional crisp thin outline (1.8-2.5 range) and generous bottom margin
    outline = round(max(1.8, min(2.5, (video_height / 1080.0) * 2.2)), 2)
    margin_v = max(28, int(round(video_height * 0.055)))
    margin_lr = max(24, int(round(video_width * 0.035)))

    header = (
        "[Script Info]\n"
        "Title: Turbo TV Streamer Clean Subtitles\n"
        "ScriptType: v4.00+\n"
        "WrapStyle: 0\n"
        "ScaledBorderAndShadow: yes\n"
        f"PlayResX: {video_width}\n"
        f"PlayResY: {video_height}\n"
        "\n"
        "[V4+ Styles]\n"
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, "
        "OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, "
        "ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, "
        "Alignment, MarginL, MarginR, MarginV, Encoding\n"
        f"Style: Default,{font_name},{size},&H00FFFFFF,&H000000FF,"
        f"&H00000000,&H64000000,0,0,0,0,100,100,0,0,1,{outline},1,"
        f"2,{margin_lr},{margin_lr},{margin_v},1\n"
        "\n"
        "[Events]\n"
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n"
    )

    dialogue_lines = [
        f"Dialogue: 0,{_format_ass_time(ev.start)},{_format_ass_time(ev.end)},Default,,0,0,0,,{ev.text}"
        for ev in events
    ]

    out = Path(out_ass_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(header + "\n".join(dialogue_lines) + "\n", encoding="utf-8")
    return str(out), events


def select_preview_timestamps(
    events: Optional[List[DialogueEvent]],
    duration: float,
    count: int = 5,
    min_start: float = 35.0,
) -> List[float]:
    """Select 5 actual dialogue timestamps (skipping intro) or evenly spaced video frames."""
    if events:
        eligible = [ev for ev in events if ev.start >= min_start]
        if len(eligible) < count:
            eligible = [ev for ev in events if ev.start >= 5.0] or events

        if len(eligible) <= count:
            chosen = eligible
        else:
            step = (len(eligible) - 1) / float(count - 1)
            chosen = [eligible[int(round(i * step))] for i in range(count)]

        timestamps: List[float] = []
        for ev in chosen:
            mid = (ev.start + ev.end) / 2.0
            ts = min(mid, ev.start + 1.5)
            if duration > 2.0:
                ts = min(ts, max(0.5, duration - 1.0))
            timestamps.append(round(max(0.1, ts), 2))
        return timestamps

    # No subtitles: pick 5 evenly spaced frames after intro
    if duration <= 5.0:
        return [round(max(0.1, duration * (i + 1) / (count + 1)), 2) for i in range(count)]

    start_pt = min(min_start, duration * 0.12)
    end_pt = max(start_pt + 1.0, duration * 0.88)
    step = (end_pt - start_pt) / float(max(1, count - 1))
    return [round(start_pt + i * step, 2) for i in range(count)]


def generate_preview_screenshots(
    video_path: str,
    timestamps: List[float],
    out_dir: str,
    ass_path: Optional[str] = None,
    fonts_dir: str = DEFAULT_FONTS_DIR,
) -> List[str]:
    """Generate JPEG preview frames using the exact same libass `-vf ass=...:fontsdir=...` filter."""
    out_root = Path(out_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    generated: List[str] = []

    vf_arg: Optional[str] = None
    if ass_path:
        esc_ass = escape_ffmpeg_filter_path(ass_path)
        esc_fonts = escape_ffmpeg_filter_path(fonts_dir)
        vf_arg = f"ass={esc_ass}:fontsdir={esc_fonts}"

    for idx, ts in enumerate(timestamps, start=1):
        jpg_path = str(out_root / f"preview_{idx}.jpg")
        # -copyts preserves original stream timestamps after fast input seeking (-ss before -i),
        # ensuring libass renders the exact subtitle cue at timestamp `ts`.
        cmd = [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-ss",
            f"{ts:.2f}",
            "-copyts",
            "-i",
            str(video_path),
        ]
        if vf_arg:
            cmd.extend(["-vf", vf_arg])
        cmd.extend(["-frames:v", "1", "-q:v", "3", jpg_path])

        res = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=False)
        if res.returncode == 0 and Path(jpg_path).is_file() and Path(jpg_path).stat().st_size > 0:
            generated.append(jpg_path)
        else:
            logger.warning("Preview %d failed at %.2fs: %s", idx, ts, res.stderr.strip())

    return generated


async def _run_ffmpeg_with_progress(
    cmd: List[str],
    duration: float,
    progress_cb: Optional[Callable[[float, float], Awaitable[None]]] = None,
) -> None:
    """Execute FFmpeg asynchronously and emit throttled progress (percent, elapsed_sec)."""
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    start_time = time.monotonic()
    last_emit = 0.0

    assert proc.stdout is not None
    while True:
        line_bytes = await proc.stdout.readline()
        if not line_bytes:
            break
        line = line_bytes.decode("utf-8", errors="ignore").strip()
        if line.startswith("out_time_us=") or line.startswith("out_time_ms="):
            raw_val = line.split("=", 1)[1].strip()
            if raw_val.isdigit():
                out_sec = int(raw_val) / 1_000_000.0
                pct = min(99.5, (out_sec / duration) * 100.0) if duration > 0 else 0.0
                now = time.monotonic()
                if progress_cb and (now - last_emit >= 4.0):
                    last_emit = now
                    await progress_cb(pct, now - start_time)

    _, stderr_bytes = await proc.communicate()
    if proc.returncode != 0:
        err_text = stderr_bytes.decode("utf-8", errors="ignore").strip()
        tail = "\n".join(err_text.splitlines()[-10:])
        raise RuntimeError(f"FFmpeg exited with code {proc.returncode}: {tail}")

    if progress_cb:
        await progress_cb(100.0, time.monotonic() - start_time)


async def remux_to_mp4(
    input_path: str,
    output_path: str,
    duration: float,
    progress_cb: Optional[Callable[[float, float], Awaitable[None]]] = None,
) -> str:
    """Fast-remux video stream to Android TV compatible MP4 with AAC audio and faststart."""
    cmd = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-nostats",
        "-i",
        str(input_path),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0?",
        "-c:v",
        "copy",
        "-c:a",
        "aac",
        "-b:a",
        "192k",
        "-movflags",
        "+faststart",
        str(output_path),
    ]
    await _run_ffmpeg_with_progress(cmd, duration, progress_cb)
    return output_path


async def burn_subtitles_to_mp4(
    input_path: str,
    ass_path: str,
    output_path: str,
    duration: float,
    fonts_dir: str = DEFAULT_FONTS_DIR,
    progress_cb: Optional[Callable[[float, float], Awaitable[None]]] = None,
) -> Tuple[str, str]:
    """Burn clean UTF-8 ASS subtitles into MP4 using Method A (`-vf ass=...:fontsdir=...`).

    Automatically selects `h264_nvenc` on Colab T4 GPUs and falls back to `libx264`.
    Returns:
        Tuple of (output_path, encoder_name).
    """
    esc_ass = escape_ffmpeg_filter_path(ass_path)
    esc_fonts = escape_ffmpeg_filter_path(fonts_dir)
    vf_filter = f"ass={esc_ass}:fontsdir={esc_fonts}"

    use_gpu = has_nvenc_gpu()
    if use_gpu:
        encoder = "h264_nvenc"
        video_args = ["-c:v", "h264_nvenc", "-preset", "p1", "-cq", "24", "-pix_fmt", "yuv420p"]
    else:
        encoder = "libx264"
        video_args = ["-c:v", "libx264", "-preset", "ultrafast", "-crf", "23", "-threads", "0", "-pix_fmt", "yuv420p"]

    cmd = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-nostats",
        "-i",
        str(input_path),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0?",
        "-vf",
        vf_filter,
        *video_args,
        "-c:a",
        "aac",
        "-b:a",
        "192k",
        "-movflags",
        "+faststart",
        str(output_path),
    ]
    await _run_ffmpeg_with_progress(cmd, duration, progress_cb)
    return output_path, encoder
