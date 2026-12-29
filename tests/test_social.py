import io
import re
import unittest

from fastapi import FastAPI
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.database import Base, get_db
from app.main import compress_image_to_webp, templates, send_system_pigeon_notification, pigeon_secret_fernet
from app.models import User
from app.social import EDITOR, social_router


def picture():
    data = io.BytesIO()
    Image.new("RGB", (100, 100), "purple").save(data, "PNG")
    return {"photo": ("test.png", data.getvalue(), "image/png")}


def token(response):
    return re.search('name="token" value="([^"]+)"', response.text)[1]


class SocialTests(unittest.TestCase):
    def setUp(self):
        engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
        self.addCleanup(engine.dispose)
        Base.metadata.create_all(engine)
        session = sessionmaker(engine)
        self.session = session
        with session() as db:
            db.add_all(User(id=i, username=str(i), email=f"{i}@private.test", password_hash="x")
                       for i in (1, 2))
            db.commit()

        def database():
            with session() as db:
                yield db

        app = FastAPI()
        app.add_middleware(SessionMiddleware, secret_key="test")
        app.dependency_overrides[get_db] = database
        app.include_router(social_router(templates, lambda req, db: db.get(User, self.owner_id) if self.owner_id else None,
                                         compress_image_to_webp, send_system_pigeon_notification, pigeon_secret_fernet))
        self.owner_id = 1
        self.owner = TestClient(app)
        self.guest = TestClient(app)
        self.profile = dict(action="profile", nick="Лиса", slug="лиса", card_public="on", list_public="on",
                            telegram="https://t.me/example", token=token(self.owner.get(EDITOR)))
        self.assertEqual(self.owner.post(EDITOR, data=self.profile, files=picture()).status_code, 200)

    def test_visibility_and_validation(self):
        card = self.guest.get("/v/лиса")
        self.assertIn("https://t.me/example", card.text)
        self.assertNotIn("private.test", card.text)
        self.assertNotIn("Instagram", card.text)
        cover = "/profile/social/image/лиса/cover"
        self.assertEqual(self.guest.get(cover).headers["content-type"], "image/webp")
        self.assertEqual(self.owner.post(EDITOR, data=dict(self.profile, site="javascript:bad")).status_code, 400)
        del self.profile["card_public"]
        self.owner.post(EDITOR, data=self.profile)
        for path in (cover, "/v/лиса"):
            self.assertEqual(self.guest.get(path).status_code, 404)
        self.assertEqual(self.guest.get("/w/лиса").status_code, 200)
        self.owner_id = 2
        self.assertEqual(self.owner.post(EDITOR, data=self.profile).status_code, 400)

    def test_guest_and_owner(self):
        data = dict(token=self.profile["token"], action="add", price="1200", title="Парик", category="Образ")
        self.owner.post(EDITOR, data=data, files=picture())
        listing = self.guest.get("/w/лиса")
        path = re.search('action="([^"]+/reserve)"', listing.text)[1]
        self.assertEqual(self.guest.post(path).status_code, 403)
        payload = {"token": token(listing)}
        self.assertIn("Вы забронировали", self.guest.post(path, data=payload).text)
        self.assertIn("уже недоступен", self.guest.post(path, data=payload).text)
        data.update(id=path.split("/")[-2], action="given")
        self.owner_id = 2
        self.owner.post(EDITOR, data=dict(self.profile, nick="Друг", slug="друг"))
        self.assertEqual(self.owner.post(EDITOR, data=data).status_code, 404)
        self.owner_id = 1
        self.owner.post(EDITOR, data=data)
        self.assertIn("Подарили", self.guest.get("/w/лиса").text)
        self.owner.post(EDITOR, data=dict(data, action="delete"))
        self.assertNotIn("Парик", self.guest.get("/w/лиса").text)

    def test_card_sections(self):
        from app.social import TAGS

        data = dict(self.profile, about="Привет!\n<em>Текст</em>", tags=[*TAGS, "лишний"],
                    boosty="https://boosty.to/example", show_donations="on",
                    donations="**Спасибо** [Поддержать](https://example.org) <script>alert(1)</script>")
        editor = self.owner.post(EDITOR, data=data)
        self.assertEqual(editor.status_code, 200)
        card = self.guest.get("/v/лиса").text
        self.assertIn("Привет!\n&lt;em&gt;Текст&lt;/em&gt;", card)
        self.assertIn('href="https://boosty.to/example"', card)
        self.assertIn("<strong>Спасибо</strong>", card)
        self.assertIn('href="https://example.org"', card)
        self.assertNotIn("<script>alert", card)
        for tag in TAGS:
            self.assertIn(tag, card)
        self.assertNotIn("лишний", card)
        del data["show_donations"]
        data.update(tags=[], about="")
        editor = self.owner.post(EDITOR, data=data)
        self.assertIn("**Спасибо**", editor.text)
        card = self.guest.get("/v/лиса").text
        for hidden in ("Спасибо", "Инфо для донатов", "Привет!", *TAGS):
            self.assertNotIn(hidden, card)

    def test_public_name_is_independent_of_address(self):
        data = dict(self.profile, nick="Ансо ✦ Белая лиса", slug="Anso")
        self.assertEqual(self.owner.post(EDITOR, data=data).status_code, 200)
        self.assertEqual(self.guest.get("/v/лиса").status_code, 404)
        data["nick"] = "Лиса и волк"
        self.owner.post(EDITOR, data=data)
        for path in ("/v/anso", "/w/anso"):
            response = self.guest.get(path)
            self.assertIn("Лиса и волк", response.text)
            self.assertIn('/static/favicon.ico', response.text)
        invalid = self.owner.post(EDITOR, data=dict(data, slug="two words"))
        self.assertEqual(invalid.status_code, 400)
        self.assertIn('value="two words"', invalid.text)
        self.assertEqual(self.guest.get("/v/anso").status_code, 200)

    def test_anonymous_gift_delivery(self):
        import zxingcpp
        from app.main import get_latest_unread_pigeon, pigeons_messenger, notifications_pigeon_delete
        from app.models import GiftPickup
        from fastapi import Request

        @self.owner.app.get("/pigeons")
        def inbox(request: Request):
            request.session["user_id"] = 1
            with self.session() as db:
                return pigeons_messenger(request, db)

        @self.owner.app.post("/delete/{note_id}")
        async def remove(note_id: int, request: Request):
            with self.session() as db:
                return await notifications_pigeon_delete(note_id, request, db)

        data = dict(self.profile, accept_gifts="on", wishlist_intro="Люблю сюрпризы!",
                    ozon="Москва, пример 1", wildberries="Москва, пример 2")
        self.assertEqual(self.owner.post(EDITOR, data=data).status_code, 200)
        card = self.guest.get("/v/лиса")
        listing = self.guest.get("/w/лиса")
        for text in (data["wishlist_intro"], data["ozon"], data["wildberries"]):
            self.assertIn(text, listing.text)
            self.assertNotIn(text, card.text)
        point = re.findall('name="point" value="([^"]+)"', listing.text)[1]
        form = dict(token=token(listing), point=point)
        path = "/w/лиса/gift"
        self.owner_id = None
        bad = self.guest.post(path, data=form, files={"qr": picture()["photo"]})
        self.assertEqual(bad.status_code, 400)
        buffer = io.BytesIO()
        symbol = zxingcpp.create_barcode("pickup-test", zxingcpp.BarcodeFormat.QRCode)
        Image.fromarray(symbol.to_image(scale=6)).save(buffer, "PNG")
        files = {"qr": ("private-name.png", buffer.getvalue(), "image/png")}
        self.assertIn("QR-код отправлен", self.guest.post(path, data=form, files=files).text)
        with self.session() as db:
            note = get_latest_unread_pigeon(db, 1)
            self.assertEqual(note["sender_alias"], "Неизвестный даритель")
            self.assertTrue(note["is_gift"])
            self.assertFalse(note["sender_user_id"])
            self.assertIsNone(get_latest_unread_pigeon(db, 2))
            gift = db.get(GiftPickup, note["id"])
            self.assertIn(data["wildberries"], gift.point)
            self.assertFalse(gift.encrypted_qr.startswith(b"\x89PNG"))
        qr_url = f"/pigeons/gifts/{note['id']}/qr"
        self.assertEqual(self.guest.get(qr_url).status_code, 404)
        self.owner_id = 2
        self.assertEqual(self.guest.get(qr_url).status_code, 404)
        self.owner_id = 1
        inbox_html = self.owner.get("/pigeons").text
        self.assertIn(qr_url, inbox_html)
        self.assertNotIn("private-name", inbox_html)
        response = self.owner.get(qr_url)
        self.assertIn("no-store", response.headers["cache-control"])
        self.assertEqual(zxingcpp.read_barcode(Image.open(io.BytesIO(response.content))).text, "pickup-test")
        data.pop("accept_gifts")
        self.owner.post(EDITOR, data=data)
        self.assertNotIn(data["ozon"], self.guest.get("/w/лиса").text)
        self.assertEqual(self.guest.post(path, data=form, files=files).status_code, 400)
        self.owner.post(f"/delete/{note['id']}", headers={"X-Requested-With": "XMLHttpRequest"})
        self.assertEqual(self.owner.get(qr_url).status_code, 404)

    def test_pickup_settings_visible_to_owner_before_enabling_gifts(self):
        from fastapi import Request

        @self.owner.app.get("/test-owner")
        def login_owner(request: Request):
            request.session["user_id"] = 1
            return {}

        self.owner.get("/test-owner")
        link = 'href="/profile/social#pickup-settings"'
        self.assertIn(link, self.owner.get("/w/лиса").text)
        self.assertNotIn(link, self.guest.get("/w/лиса").text)
        editor = self.owner.get(EDITOR).text
        block = editor.split('id="pickup-settings">')[1].split("</div>")[0]
        self.assertIn('name="ozon"', block)
        self.assertIn('name="wildberries"', block)
