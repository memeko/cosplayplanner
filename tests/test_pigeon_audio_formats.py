import asyncio
import io
import unittest
from fastapi import HTTPException
from starlette.datastructures import UploadFile, Headers
from app.pigeon_files import read_attachment

# Valid-size ISO BMFF ftyp box preceded by a legal padding box, as Android may emit.
PAD = b"\x00\x00\x00\x08free"
FTYP = b"\x00\x00\x00\x18ftypM4A \x00\x00\x00\x00isommp42"
class PigeonMediaFormats(unittest.TestCase):
    def upload(self, mime, filename, payload=PAD+FTYP):
        f=UploadFile(io.BytesIO(payload),filename=filename,headers=Headers({"content-type":mime}))
        return asyncio.run(read_attachment(f,None))
    def test_m4a_aliases_and_padding(self):
        for mime in ("audio/mp4","audio/x-m4a","audio/m4a","audio/aac","video/mp4","application/octet-stream"):
            with self.subTest(mime=mime):
                self.assertEqual(self.upload(mime,"voice.m4a"),("m4a",PAD+FTYP))
    def test_reject_non_media_even_if_suffix_matches(self):
        with self.assertRaises(HTTPException):
            self.upload("audio/mp4","voice.m4a",b"not audio")
    def test_video_remains_video(self):
        self.assertEqual(self.upload("video/mp4","video.mp4"),("mp4",PAD+FTYP))
if __name__=="__main__":unittest.main()
