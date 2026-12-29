import hashlib
import io
import re
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import zxingcpp
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse, Response
from PIL import Image, ImageOps
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .database import get_db
from .models import FestivalNotification, GiftPickup, SocialPage, User, Wish

EDITOR = "/profile/social"
FIELDS = {
    "contact": "Для связи", "email": "Электронная почта", "site": "Сайт",
    "telegram": "Telegram", "vk": "ВКонтакте", "instagram": "Instagram*",
    "tiktok": "TikTok", "youtube": "YouTube", "twitter": "Twitter (X)**",
    "bluesky": "Bluesky", "boosty": "Boosty (Бусти)", "other": "Ещё одна ссылка",
}
TAGS = (
    "ищу сокосплееров", "открыт(а) к проектам", "лектор", "вигмейкер",
    "крафтер", "швея", "фотограф", "открыт(а) к сотрудничеству",
)
STATES = {"free": "Свободно", "reserved": "Бронь", "given": "Подарили"}


POINTS = {"ozon": "Ozon", "wildberries": "Wildberries"}


def pickup_options(page):
    if not page or not page.contacts.get("accept_gifts"):
        return {}
    options = {}
    for key, name in POINTS.items():
        address = page.contacts.get(key)
        if address:
            label = f"{name} · {address}"
            # Bind an open form to its original recipient and pickup point.
            value = hashlib.sha256(f"{page.user_id}:{label}".encode()).hexdigest()
            options[value] = label
    return options


def extract_pickup_qr(upload):
    if not getattr(upload, "filename", None) or upload.size > 5_000_000:
        raise ValueError("Выберите изображение до 5 МБ.")
    try:
        with Image.open(upload.file, formats=("JPEG", "PNG", "WEBP")) as source:
            if source.width * source.height > 12_000_000:
                raise ValueError("Уменьшите изображение до 12 Мп.")
            codes = zxingcpp.read_barcodes(source.convert("L"), formats=zxingcpp.BarcodeFormat.QRCode)
    except (Image.DecompressionBombError, OSError, RuntimeError) as exc:
        raise ValueError("Не удалось прочитать изображение. Загрузите PNG, JPEG или WebP.") from exc
    if len(codes) != 1:
        raise ValueError("Нужен один читаемый QR-код. Обрежьте скриншот и попробуйте снова.")
    # Keep only the detected modules, without screenshot pixels or metadata.
    qr = ImageOps.expand(Image.fromarray(codes[0].to_image(scale=6)), border=24, fill=255)
    check = zxingcpp.read_barcode(qr, formats=zxingcpp.BarcodeFormat.QRCode)
    if not check or check.bytes != codes[0].bytes:
        raise ValueError("QR-код плохо читается. Попробуйте более чёткое изображение.")
    output = io.BytesIO()
    qr.save(output, format="PNG")
    return output.getvalue()


def field(form, key, limit=1000, required=False):
    value = form.get(key, "")
    if not isinstance(value, str) or len(value) > limit or (required and not value.strip()):
        raise ValueError("Проверьте заполнение и длину полей.")
    return value.strip()


def url(value):
    if value:
        parsed = urlsplit(value)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None:
            raise ValueError("Укажите полную ссылку с https:// или http://")
    return value


async def checked_form(request: Request):
    form = await request.form(max_files=1, max_fields=48)
    try:
        token = request.session.get("social_token")
        if not token or form.get("token") != token:
            raise HTTPException(403, "Обновите страницу и повторите попытку.")
        yield form
    finally:
        await form.close()


def social_router(templates, current_user, compress, send_pigeon, cipher):
    router = APIRouter()

    def render(request, mode, page, items=(), status=200, **extra):
        token = request.session.setdefault("social_token", secrets.token_urlsafe())
        return templates.TemplateResponse(
            request=request, name="social.html", status_code=status,
            headers={"Cache-Control": "private, no-store"},
            context=dict(mode=mode, page=page, items=items, token=token,
                         fields=FIELDS, tags=TAGS, states=STATES, points=POINTS,
                         options=pickup_options(page), **extra),
        )

    def photo(form, width):
        upload = form.get("photo")
        if not getattr(upload, "filename", None):
            return None
        data = upload.file.read(10_000_001)
        if len(data) > 10_000_000:
            raise ValueError("Фото должно быть до 10 МБ.")
        try:
            with Image.open(io.BytesIO(data)) as image:
                if image.width * image.height > 32_000_000:
                    raise ValueError("Уменьшите фото до 32 мегапикселей.")
            return compress(data, max_width=width, max_output_bytes=350_000)[0]
        except (Image.DecompressionBombError, OSError, ValueError) as exc:
            raise ValueError("Не удалось обработать фото. Попробуйте JPEG или PNG до 32 Мп.") from exc

    def wishes(db, page):
        return db.scalars(select(Wish).where(Wish.user_id == page.user_id)
                          .order_by(Wish.category, Wish.title)).all() if page else []

    @router.get(EDITOR)
    def editor(request: Request, db: Session = Depends(get_db)):
        user = current_user(request, db)
        if not user:
            return RedirectResponse("/login", 303)
        page = db.get(SocialPage, user.id)
        return render(request, "edit", page, wishes(db, page), suggested=user.cosplay_nick or "")

    @router.post(EDITOR)
    def save(request: Request, form=Depends(checked_form), db: Session = Depends(get_db)):
        user = current_user(request, db)
        if not user:
            return RedirectResponse("/login", 303)
        page = db.get(SocialPage, user.id)
        action = field(form, "action")
        try:
            if action == "profile":
                nick = field(form, "nick", 50, True)
                slug = field(form, "slug", 50).lower()
                if not re.fullmatch(r"[\w.-]+", slug) or slug in (".", ".."):
                    raise ValueError("Для адреса используйте буквы, цифры, точку, дефис или подчёркивание.")
                contacts = {}
                for key in FIELDS:
                    value = field(form, key)
                    if not value:
                        continue
                    if key == "email" and not re.fullmatch(r'[^\s@?#%]+@[^\s@?#%]+', value):
                        raise ValueError("Проверьте адрес почты.")
                    contacts[key] = value if key in ("contact", "email") else url(value)
                if page is None:
                    page = SocialPage(user_id=user.id)
                    db.add(page)
                page.nick, page.slug = nick, slug
                contacts["about"] = field(form, "about", 3000)
                contacts["donations"] = field(form, "donations", 10000)
                contacts["show_donations"] = "show_donations" in form
                selected = form.getlist("tags")
                contacts["tags"] = [tag for tag in TAGS if tag in selected]
                contacts["wishlist_intro"] = field(form, "wishlist_intro", 3000)
                contacts["accept_gifts"] = "accept_gifts" in form
                for key in POINTS:
                    contacts[key] = field(form, key, 300)
                if contacts["accept_gifts"] and not any(contacts[k] for k in POINTS):
                    raise ValueError("Для анонимных подарков укажите хотя бы один пункт выдачи.")
                page.contacts = contacts
                page.card_public = "card_public" in form
                page.list_public = "list_public" in form
                cover = photo(form, 1400)
                if cover or "remove" in form:
                    page.cover = cover
            elif not page:
                raise ValueError("Сначала сохраните ник и адрес визитки.")
            elif action == "add":
                picture = photo(form, 720)
                if not picture:
                    raise ValueError("Выберите фото подарка.")
                price = field(form, "price", 9)
                if price and not price.isdecimal():
                    raise ValueError("Укажите цену в целых рублях.")
                db.add(Wish(id=secrets.token_hex(16), user_id=user.id, photo=picture,
                            title=field(form, "title", 100, True),
                            category=field(form, "category", 60, True),
                            link=url(field(form, "link")), price=int(price) if price else None))
            else:
                item = db.get(Wish, field(form, "id"))
                if not item or item.user_id != user.id:
                    raise HTTPException(404)
                if action == "delete":
                    db.delete(item)
                elif action in ("free", "given"):
                    item.state = action
                else:
                    raise HTTPException(400)
            db.commit()
        except (ValueError, IntegrityError) as exc:
            db.rollback()
            page = db.get(SocialPage, user.id)
            message = "Этот адрес визитки уже занят. Выберите другой адрес." if isinstance(exc, IntegrityError) else str(exc)
            return render(request, "edit", page, wishes(db, page), error=message,
                          suggested=user.cosplay_nick or "", status=400,
                          draft=form if action == "profile" else None)
        return RedirectResponse(EDITOR + ("?saved=1" if action == "profile" else "#gifts"), 303)

    def public(db, nick, flag):
        page = db.scalar(select(SocialPage).join(User).where(SocialPage.slug == nick.lower(), flag))
        if not page:
            raise HTTPException(404)
        return page

    @router.get("/v/{nick}")
    def card(nick: str, request: Request, db: Session = Depends(get_db)):
        return render(request, "card", public(db, nick, SocialPage.card_public))

    @router.get("/w/{nick}")
    def wishlist(nick: str, request: Request, db: Session = Depends(get_db)):
        page = public(db, nick, SocialPage.list_public)
        return render(request, "list", page, wishes(db, page),
                      gift_sent=request.session.pop("gift_sent_to", None) == page.slug)

    @router.post("/w/{nick}/gift")
    def send_gift(nick: str, request: Request, form=Depends(checked_form), db: Session = Depends(get_db)):
        page = public(db, nick, SocialPage.list_public)
        try:
            point = pickup_options(page).get(field(form, "point"))
            if not point:
                raise ValueError("Пункт выдачи изменился или приём подарков закрыт. Проверьте адрес.")
            recent = db.scalar(select(func.count()).select_from(GiftPickup).join(FestivalNotification).where(
                FestivalNotification.user_id == page.user_id,
                FestivalNotification.created_at >= datetime.now(timezone.utc) - timedelta(hours=1),
            ))
            if recent >= 10:
                raise ValueError("Слишком много отправлений за последний час. Попробуйте позже.")
            qr = extract_pickup_qr(form.get("qr"))
        except ValueError as exc:
            return render(request, "list", page, wishes(db, page), gift_error=str(exc), status=400)
        note = send_pigeon(db, recipient=db.get(User, page.user_id), sender_alias="Неизвестный даритель",
                           message_body="Вам отправили подарок! Откройте «Голуби», чтобы увидеть пункт выдачи и QR-код.")
        note.gift = GiftPickup(point=point, encrypted_qr=cipher.encrypt(qr))
        db.commit()
        request.session["gift_sent_to"] = page.slug
        return RedirectResponse(f"/w/{page.slug}#anonymous-gift", 303)

    @router.get("/pigeons/gifts/{notification_id}/qr")
    def gift_qr(notification_id: int, request: Request, db: Session = Depends(get_db)):
        user = current_user(request, db)
        if not user:
            raise HTTPException(404)
        gift = db.scalar(select(GiftPickup).join(FestivalNotification).where(
            GiftPickup.notification_id == notification_id, FestivalNotification.user_id == user.id))
        if not gift:
            raise HTTPException(404)
        return Response(cipher.decrypt(gift.encrypted_qr), media_type="image/png",
                        headers={"Cache-Control": "private, no-store", "Cross-Origin-Resource-Policy": "same-origin"})

    @router.post("/w/{nick}/{item_id}/reserve")
    def reserve(nick: str, item_id: str, request: Request, form=Depends(checked_form),
                db: Session = Depends(get_db)):
        page = public(db, nick, SocialPage.list_public)
        result = db.execute(update(Wish).where(
            Wish.id == item_id, Wish.user_id == page.user_id, Wish.state == "free",
            select(SocialPage.user_id).where(SocialPage.user_id == page.user_id,
                SocialPage.slug == nick.lower(), SocialPage.list_public).exists()
        ).values(state="reserved").execution_options(synchronize_session=False))
        db.commit()
        return RedirectResponse(f"/w/{nick}?result={'ok' if result.rowcount else 'taken'}", 303)

    @router.get("/profile/social/image/{slug}/{key}")
    def image(slug: str, key: str, request: Request, db: Session = Depends(get_db)):
        page = db.scalar(select(SocialPage).join(User).where(SocialPage.slug == slug))
        if not page:
            raise HTTPException(404)
        visible = page.card_public if key == "cover" else page.list_public
        if not visible and request.session.get("user_id") != page.user_id:
            raise HTTPException(404)
        data = page.cover if key == "cover" else db.scalar(
            select(Wish.photo).where(Wish.id == key, Wish.user_id == page.user_id))
        if not data:
            raise HTTPException(404)
        return Response(data, media_type="image/webp", headers={"Cache-Control": "private, no-store"})

    return router
