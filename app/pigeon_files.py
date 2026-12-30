"""Private files for pigeon messages. Stored outside static and public media roots."""
import hashlib
import io
import os
from pathlib import Path

from fastapi import HTTPException
from PIL import Image

TYPES = {"webp": "image/webp", "mp4": "video/mp4", "m4a": "audio/mp4", "mp3": "audio/mpeg", "webm": "video/webm"}


def location(note, extension):
    root = Path(os.environ.get("PIGEON_FILES_DIR") or ("/data/pigeon_files" if Path("/data").is_dir() else ".pigeon_files"))
    digest = hashlib.sha256(note.message.encode()).hexdigest()
    return root / f"{note.id}-{digest}.{extension}"


def is_iso_media(data):
    # MPEG-4 audio may start with a padding/free box instead of ftyp.
    pos = 0
    while pos + 8 <= min(len(data), 65536):
        size = int.from_bytes(data[pos:pos+4], "big")
        kind = data[pos+4:pos+8]
        header = 8
        if size == 1:
            if pos + 16 > len(data):
                return False
            size = int.from_bytes(data[pos+8:pos+16], "big")
            header = 16
        if size == 0:
            size = len(data) - pos
        if size < header or pos + size > len(data):
            return False
        if kind == b"ftyp":
            return size >= header + 8
        pos += size
    return False


async def read_attachment(upload, compress):
    data = await upload.read(50 * 1024 * 1024 + 1)
    if not data or len(data) > 50 * 1024 * 1024:
        raise HTTPException(413, "Выберите непустой файл до 50 МБ")
    mime = (upload.content_type or "").split(";", 1)[0].strip().lower()
    extension = Path(getattr(upload, "filename", "") or "").suffix.lower()
    if mime.startswith("image/"):
        try:
            with Image.open(io.BytesIO(data)) as image:
                if image.width * image.height > 32000000:
                    raise ValueError()
            return "webp", compress(data, max_width=2048, max_output_bytes=2000000)[0]
        except (Image.DecompressionBombError, ValueError, OSError) as exc:
            raise HTTPException(422, "Не удалось прочитать изображение до 32 Мп") from exc
    if is_iso_media(data):
        if mime in ("audio/mp4", "audio/x-m4a", "audio/m4a", "audio/aac") or (
                extension == ".m4a" and mime in ("video/mp4", "application/octet-stream", "")):
            return "m4a", data
        if mime == "video/mp4" or (mime == "application/octet-stream" and extension == ".mp4"):
            return "mp4", data
    if mime == "video/webm" and data.startswith(b"\x1aE\xdf\xa3"):
        return "webm", data
    if (mime in ("audio/mpeg", "audio/mp3", "audio/x-mp3") or (mime == "application/octet-stream" and extension == ".mp3")) and (data.startswith(b"ID3") or data.startswith(b"\xff")):
        return "mp3", data
    raise HTTPException(422, "Поддерживаются фотографии, MP4, WebM, M4A и MP3")
