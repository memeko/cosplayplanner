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


async def read_attachment(upload, compress):
    data = await upload.read(50 * 1024 * 1024 + 1)
    if not data or len(data) > 50 * 1024 * 1024:
        raise HTTPException(413, "Выберите непустой файл до 50 МБ")
    mime = upload.content_type or ""
    if mime.startswith("image/"):
        try:
            with Image.open(io.BytesIO(data)) as image:
                if image.width * image.height > 32000000:
                    raise ValueError()
            return "webp", compress(data, max_width=2048, max_output_bytes=2000000)[0]
        except (Image.DecompressionBombError, ValueError, OSError) as exc:
            raise HTTPException(422, "Не удалось прочитать изображение до 32 Мп") from exc
    if data[4:8] == b"ftyp":
        if mime in ("audio/mp4", "audio/x-m4a"):
            return "m4a", data
        if mime == "video/mp4":
            return "mp4", data
    if mime == "video/webm" and data.startswith(b"\x1aE\xdf\xa3"):
        return "webm", data
    if mime == "audio/mpeg" and (data.startswith(b"ID3") or data.startswith(b"\xff")):
        return "mp3", data
    raise HTTPException(422, "Поддерживаются фотографии, MP4, WebM, M4A и MP3")
