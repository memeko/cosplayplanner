"""Account-scoped Android workspace. Uses the same records as the web views."""
import re
import secrets
import hashlib
import json
from pathlib import Path
from uuid import uuid4
from datetime import date
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .database import get_db
from .models import (CosplanCard, Festival, InProgressCard, SocialPage, Wish,
                     User, Photoset, ContentPlanPost, RehearsalEntry)
from .social import field, url, STATES, FIELDS, POINTS, photo

router = APIRouter(prefix="/api/mobile/workspace")


def workspace_snapshot(m, db, user, today):
    cards = db.scalars(select(CosplanCard).where(CosplanCard.user_id == user.id)).all()
    hidden = set(m.get_options(db, user.id, m.COPROPLAYER_HIDDEN_CARD_GROUP))
    columns, hidden_people = m.build_coproplayer_columns(db, user, cards)
    partners = [
        dict(label=c["label"], cards=[
            dict(id=i.id, title=i.character_name, fandom=i.fandom, shared=i.is_shared_copy, project=i.plan_type == "project", completed=i.is_completed)
            for i in c["cards"] if str(i.id) not in hidden
        ]) for k, c in columns.items() if k not in hidden_people
    ]
    frozen = set(db.scalars(select(InProgressCard.cosplan_card_id).where(
        InProgressCard.user_id == user.id, InProgressCard.is_frozen.is_(True))))
    dates = {name.strip().casefold(): day for name, day in db.execute(select(Festival.name, Festival.event_date)
             .where(Festival.user_id == user.id, Festival.event_date.isnot(None)).order_by(Festival.event_date.desc()))}
    costs, totals = [], {}
    owned = [card for card in cards if not card.is_shared_copy]
    for card in owned:
        if card.id in frozen or card.is_completed:
            continue
        anchor = m.card_anchor_date_for_budget(card, dates)
        if not anchor:
            anchor = max((d for d in (card.costume_deadline, card.shoes_deadline, card.craft_deadline,
                                      card.wig_deadline, card.submission_date) if d), default=None)
        if anchor and anchor < today:
            continue
        amounts = {}
        m.estimate_card_total_and_currency(card, by_currency=amounts)
        for unit, value in amounts.items():
            if value and re.fullmatch("[A-Z]{3}", unit):
                totals[unit] = totals.get(unit, 0) + value
                costs.append(dict(id=card.id, title=card.character_name, date=anchor, amount=value, unit=unit))
    units = [dict(unit=u, amount=v, limit=m.get_user_option_value(db, user.id, "planner_limit_" + u))
             for u, v in sorted(totals.items())]
    page = db.get(SocialPage, user.id)
    social = dict(nick=m.preferred_user_alias(user), slug="")
    if page:
        social.update(page.contacts or {})
        social.update(nick=page.nick, slug=page.slug, card_public=page.card_public, list_public=page.list_public,
                      card_url=f"{m.SITE_URL.rstrip('/')}/v/{quote(page.slug)}",
                      list_url=f"{m.SITE_URL.rstrip('/')}/w/{quote(page.slug)}")
    wishes = [dict(id=w.id, title=w.title, category=w.category, price=w.price, link=w.link, state=STATES.get(w.state))
              for w in db.scalars(select(Wish).where(Wish.user_id == user.id).order_by(Wish.category, Wish.title))]
    drafts = [draft_snapshot(p)
              for p in db.scalars(select(ContentPlanPost).where(ContentPlanPost.user_id == user.id,
                  ContentPlanPost.status == "draft").order_by(ContentPlanPost.id.desc()))]
    return dict(
        gallery=m.get_user_profile_photo_urls(db, user.id),
        profile=dict(access=m.user_has_content_plan_access(db, user), nick=user.cosplay_nick, login=user.username, city=user.home_city, avatar=m.user_avatar_url(user),
                     birthday=user.birth_date, about=m.get_user_option_value(db, user.id, m.PROFILE_ABOUT_MARKDOWN_GROUP),
                     telegram=bool(user.telegram_chat_id), vk=bool(user.vk_bot_user_id),
                     code=bool(user.telegram_secret_code_hash), vk_bot=m.VK_BOT_COMMUNITY_DOMAIN),
        social=social, wishes=wishes, partners=partners, drafts=drafts,
        owned=[dict(id=c.id, title=c.character_name, frozen=c.id in frozen) for c in owned],
        units=units, costs=costs, periods={u: m.get_user_option_value(db, user.id, "planner_period_" + u)
                                         for u in set(totals) | {"RUB", "USD", "EUR"}},
        limits={u: m.get_user_option_value(db, user.id, "planner_limit_" + u)
                for u in set(totals) | {"RUB", "USD", "EUR"}},
    )


def draft_revision(post):
    data = [post.title, post.description, post.telegram_body_html, post.rubric,
            str(post.publish_date), post.publish_time, post.telegram_photos_json,
            post.status, str(post.updated_at), post.shared_pair_id,
            str(post.telegram_published_at), str(post.vk_published_at),
            str(post.pinterest_published_at), str(post.threads_published_at), str(post.rednote_published_at)]
    return hashlib.sha256(json.dumps(data, ensure_ascii=False, default=str).encode()).hexdigest()


def draft_snapshot(post):
    published = any((post.telegram_published_at, post.vk_published_at, post.pinterest_published_at,
                     post.threads_published_at, post.rednote_published_at))
    return dict(id=post.id, title=post.title, body=post.description,
                edit_body=post.telegram_body_html if post.telegram_body_html is not None else (post.description or ""),
                date=post.publish_date, publish_date=post.publish_date, publish_time=post.publish_time,
                rubric=post.rubric, media=len(post.telegram_photos_json or []),
                revision=draft_revision(post), editable=not (post.shared_pair_id or published))


async def draft_update(m, db, user, form, action, key):
    if not m.user_has_content_plan_access(db, user):
        raise HTTPException(403, "Нет доступа к контент-плану")
    post = db.scalar(select(ContentPlanPost).where(ContentPlanPost.id == key,
                    ContentPlanPost.user_id == user.id, ContentPlanPost.status == "draft").with_for_update())
    if post is None:
        raise HTTPException(404, "Черновик не найден")
    if not draft_snapshot(post)["editable"]:
        raise HTTPException(409, "Совместный или опубликованный пост изменяйте на сайте")
    if form.get("revision") != draft_revision(post):
        raise HTTPException(409, "Черновик изменился. Обновите контент-план")
    if action == "draft-delete":
        db.delete(post)
        return
    title = field(form, "title", 255, True)
    rubric = field(form, "rubric", 120) or "Неизвестно"
    raw_date = field(form, "publish_date", 10)
    day = date.fromisoformat(raw_date) if raw_date else None
    raw_time = field(form, "publish_time", 8)
    time = m.parse_time_hhmm(raw_time) if raw_time else None
    if raw_time and (not time or not day):
        raise ValueError("Укажите дату и время в формате ЧЧ:ММ")
    body = field(form, "body", 50000)
    refs = list(post.telegram_photos_json or [])
    uploads = [u for u in form.getlist("media_files") if getattr(u, "filename", "")]
    if len(refs) + len(uploads) > 10:
        raise ValueError("В черновике может быть не более 10 медиафайлов")
    # Validate every attachment before storing; keep all existing media.
    pending = []
    for upload in uploads:
        suffix = Path(upload.filename).suffix.lower()
        content_type = str(upload.content_type or "").lower()
        if suffix not in {".jpg", ".jpeg", ".png", ".webp", ".gif", ".mp4", ".mov", ".webm"} or not content_type.startswith(("image/", "video/")):
            raise ValueError("Неподдерживаемый формат медиа")
        payload = await upload.read(50 * 1024 * 1024 + 1)
        if not payload or len(payload) > 50 * 1024 * 1024:
            raise ValueError("Файл пустой или больше 50 МБ")
        pending.append((suffix, payload))
    # Avoid re-sanitizing an untouched rich-text body or replacing its preview.
    original = post.telegram_body_html if post.telegram_body_html is not None else (post.description or "")
    if body != original.strip():
        post.telegram_body_html = m.bleach.clean(body, tags=["b","strong","i","em","u","s","a","br","p","ul","ol","li"], attributes={"a":["href"]})
        post.description = re.sub(r"<[^>]+>", " ", body)[:1000]
    if pending:
        directory = Path("app/static/uploads/content-lab")
        directory.mkdir(parents=True, exist_ok=True)
        for suffix, payload in pending:
            name = uuid4().hex + suffix
            (directory / name).write_bytes(payload)
            refs.append(f"/static/uploads/content-lab/{name}")
        post.telegram_photos_json = refs
    post.title, post.rubric = title, rubric
    post.publish_date, post.publish_time = day, time
    post.rubric_tag = m.get_content_rubric_tags(db, user.id).get(rubric)
    m.remember_options(db, user.id, "content_rubric", [rubric])


def social_update(m, db, user, data, action):
    page = db.get(SocialPage, user.id)
    if action == "social":
        slug = field(data, "slug", 50, True).lower()
        if not re.fullmatch(r"[\w.-]+", slug) or slug in (".", ".."):
            raise ValueError("Для адреса используйте буквы, цифры, точку, дефис или подчёркивание")
        if page is None:
            page = SocialPage(user_id=user.id)
            db.add(page)
        page.slug, page.nick = slug, field(data, "nick", 50, True)
        contacts = dict(page.contacts or {})
        for key in FIELDS:
            if key not in data:
                continue
            val = field(data, key)
            if key == "email" and val and not re.fullmatch(r'[^\s@?#%]+@[^\s@?#%]+', val):
                raise ValueError("Проверьте адрес почты")
            contacts[key] = val if key in ("email", "contact") else url(val)
        for key in ("about", "wishlist_intro", *POINTS):
            if key in data:
                contacts[key] = field(data, key, 300 if key in POINTS else 3000)
        if "accept_gifts" in data:
            contacts["accept_gifts"] = data.get("accept_gifts") == "true"
        if contacts.get("accept_gifts") and not any(contacts.get(k) for k in POINTS):
            raise ValueError("Укажите пункт выдачи")
        page.contacts = contacts
        page.card_public = data.get("card_public") == "true"
        page.list_public = data.get("list_public") == "true"
        cover = photo(data, 1400, m.compress_image_to_webp)
        if cover:
            page.cover = cover
    elif not page:
        raise ValueError("Сначала настройте визитку")
    else:
        key = field(data, "id")
        wish = db.get(Wish, key) if key else None
        if key and (not wish or wish.user_id != user.id):
            raise HTTPException(404, "Подарок не найден")
        if action == "wish":
            picture = photo(data, 720, m.compress_image_to_webp)
            if not wish:
                if not picture:
                    raise ValueError("Выберите фотографию")
                wish = Wish(id=secrets.token_hex(16), user_id=user.id, photo=picture)
                db.add(wish)
            price = field(data, "price", 9)
            if price and not price.isdecimal():
                raise ValueError("Цена должна быть в целых рублях")
            if picture:
                wish.photo = picture
            wish.title = field(data, "title", 100, True)
            wish.category = field(data, "category", 60, True)
            wish.price = int(price) if price else None
            wish.link = url(field(data, "link"))
        elif not wish:
            raise HTTPException(404, "Подарок не найден")
        elif action == "wish-delete":
            db.delete(wish)
        else:
            wish.state = "given" if action == "given" else "free"


def shoot_update(m, db, user, form, action, key):
    item = m.accessible_photoset(db, user, key) if key else None
    if not item and (key or action != "shoot"):
        raise HTTPException(404, "Фотосет не найден")
    if not item:
        item = Photoset(user_id=user.id)
        db.add(item)
    elif form.get("revision") != m.mobile_shoot_revision(item):
        raise HTTPException(409, "Обновите фотосет перед изменением")
    def number(name):
        raw = field(form, name, 15).replace(",", ".") or "0"
        if not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,2})?", raw):
            raise ValueError("Проверьте стоимость и количество")
        return float(raw)
    if action == "shoot":
        item.title, item.fandom = field(form, "title", 255, True), field(form, "fandom", 255, True)
        item.characters_json = [v.strip() for v in field(form, "characters", 3000, True).splitlines() if v.strip()]
        item.shooting_date = date.fromisoformat(form["date"]) if form.get("date") else None
        item.studio_name, item.studio_address = field(form, "studio", 255), field(form, "address")
        for k in ("start", "end"):
            value = field(form, k)
            if value and not m.parse_time_hhmm(value):
                raise ValueError("Введите время в формате ЧЧ:ММ")
            setattr(item, "shooting_time_" + k, value or None)
    elif action == "estimate":
        for k in ("hourly_price", "rental_hours", "travel_to_price", "travel_from_price",
                  "smoke_machine_price", "dressing_room_hours", "dressing_room_hourly_price"):
            setattr(item, k, number(k))
        item.smoke_machine_required = form.get("smoke") == "true"
    elif action == "prop":
        qty = int(field(form, "quantity", 6) or 1)
        if qty < 1:
            raise ValueError("Укажите количество")
        item.props_json = [*(item.props_json or []), dict(name=field(form, "name", 255, True),
                            quantity=qty, price=number("price"), packed=False, image_url="")]
    elif action == "frame":
        if not m.user_has_premium_status(db, user):
            raise HTTPException(403, "Раскадровка доступна с премиумом")
        item.storyboard_rows_json = [*(item.storyboard_rows_json or []), dict(
            who=field(form, "who", 255, True), comment=field(form, "comment"),
            reference_url=url(field(form, "link")), done=False)]
    elif action == "ref":
        refs = dict(item.references_json or {})
        kind = field(form, "kind")
        if kind not in ("poses", "light", "location"):
            raise ValueError("Выберите раздел")
        picture = photo(form, 1400, m.compress_image_to_webp)
        if picture:
            filename = "ref-" + secrets.token_hex(16) + ".webp"
            (m.media_storage_path() / filename).write_bytes(picture)
            link = "/media/" + filename
        else:
            link = url(field(form, "link", 1000, True))
        refs[kind] = [*refs.get(kind, []), link]
        item.references_json = refs
    elif action == "remove-row":
        attr = {"task": "tasks_json", "prop": "props_json", "expense": "extra_expenses_json"}.get(form.get("kind"))
        if not attr:
            raise ValueError("Выберите строку")
        rows = list(getattr(item, attr) or [])
        pos = int(form.get("index", "-1"))
        if not 0 <= pos < len(rows):
            raise ValueError("Обновите список")
        rows.pop(pos)
        setattr(item, attr, rows)


@router.post("/{action}")
async def mobile_action(action: str, request: Request, db: Session = Depends(get_db)):
    from . import main as m
    user = m.current_user(request, db)
    if not user:
        raise HTTPException(401, "Войдите в аккаунт")
    if request.headers.get("x-planner-client") != "android":
        raise HTTPException(403, "Требуется мобильный клиент")
    async with request.form(max_files=10) as form:
        try:
            key = int(form.get("id") or 0) if action not in {"wish", "wish-delete", "free", "given"} else 0
            if action in ("social", "wish", "wish-delete", "given", "free"):
                social_update(m, db, user, form, action)
            elif action in ("draft-edit", "draft-delete"):
                await draft_update(m, db, user, form, action, key)
            elif action in ("shoot", "prop", "estimate", "ref", "frame", "remove-row"):
                shoot_update(m, db, user, form, action, key)
            elif action in ("pause", "resume", "rehearse"):
                card = db.scalar(select(CosplanCard).where(CosplanCard.id == key, CosplanCard.user_id == user.id,
                                                           CosplanCard.is_shared_copy.is_(False)))
                if not card:
                    raise HTTPException(404, "Косплан недоступен")
                if action == "rehearse":
                    day = date.fromisoformat(field(form, "entry_date", 10, True))
                    time = m.parse_time_hhmm(field(form, "time"))
                    if form.get("time") and not time:
                        raise ValueError("Укажите время в формате ЧЧ:ММ")
                    rc = m.get_or_create_rehearsal_card(db, user_id=user.id, cosplan_card=card)
                    if sum(e.status in m.REHEARSAL_ACTIVE_STATUS_SET for e in rc.entries) >= 10:
                        raise ValueError("Достигнут лимит в 10 дат")
                    if form.get("place"):
                        card.performance_rehearsal_point = field(form, "place", 255)
                    proposed = card.plan_type == "project" and card.project_leader and not m.can_manage_project_card(user, card)
                    db.add(RehearsalEntry(rehearsal_card=rc, user_id=user.id, cosplan_card_id=key,
                                          proposed_by_user_id=user.id, source_type=m.REHEARSAL_SOURCE_PARTICIPANT,
                                          status="proposed" if proposed else "approved", entry_date=day, entry_time=time))
                else:
                    progress = db.scalar(select(InProgressCard).where(InProgressCard.cosplan_card_id == key,
                                                                     InProgressCard.user_id == user.id))
                    if not progress:
                        progress = InProgressCard(user_id=user.id, cosplan_card_id=key)
                        db.add(progress)
                    progress.is_frozen = action == "pause"
            elif action == "profile":
                nick = m.normalize_username(field(form, "nick", 100))
                old = m.normalize_username(user.cosplay_nick)
                if nick != old:
                    if nick and any(nick.casefold() == a.casefold() for a in m.other_aliases(db, user.id)):
                        raise ValueError("Ник уже занят")
                    user.cosplay_nick = nick or None
                    m.sync_user_alias_references(db, user=user, old_username=user.username, old_cosplay_nick=old)
                user.home_city = m.normalize_city_label(field(form, "city", 255)) or None
                user.birth_date = date.fromisoformat(form["birthday"]) if form.get("birthday") else None
                m.set_user_option_value(db, user.id, m.PROFILE_ABOUT_MARKDOWN_GROUP, field(form, "about", 8000))
            elif action in ("gallery", "remove-photo"):
                photos = m.get_user_profile_photo_urls(db, user.id)
                if action == "gallery":
                    if len(photos) >= 10 or not form.get("image"):
                        raise ValueError("Выберите фото. В галерее может быть до 10 снимков")
                    uploaded = await m.media_upload_profile_image(request, form["image"], db)
                    photos.append(uploaded["path"])
                else:
                    photos = [p for p in photos if p != field(form, "path", 3000, True)]
                m.replace_user_option_values(db, user.id, m.PROFILE_PHOTO_URL_GROUP, photos)
            elif action == "code":
                m.set_user_bot_secret_code(user, field(form, "code", 128, True), db)
            elif action == "unlink-vk":
                user.vk_bot_user_id = user.vk_bot_peer_id = user.vk_bot_linked_at = None
            elif action == "unlink-tg":
                user.telegram_chat_id = user.telegram_username = user.telegram_linked_at = None
                m.set_user_option_value(db, user.id, m.CONTENT_PLAN_ACCESS_VERIFIED_GROUP, "")
            elif action == "partner":
                name = m.normalize_username(field(form, "nick", 100, True))
                if not name or m.user_matches_alias(user, name):
                    raise ValueError("Укажите ник сокосплеера")
                m.remember_options(db, user.id, m.COPROPLAYER_BOARD_GROUP, [name])
            elif action in ("apply", "respond", "drop-rehearsal", "access"):
                m.pop_flash(request)
                if action == "apply":
                    await m.festival_application_create(key, request, db)
                elif action == "respond":
                    await m.rehearsals_respond(key, request, db)
                elif action == "access":
                    await m.my_calendar_content_access_check(request, db)
                else:
                    await m.rehearsals_entry_delete(key, request, db)
                flash = m.pop_flash(request) or {}
                if flash.get("kind") == "error":
                    raise ValueError(flash["text"])
            else:
                raise HTTPException(404)
            db.commit()
        except IntegrityError as exc:
            db.rollback()
            raise HTTPException(409, "Адрес или имя уже заняты. Обновите данные.") from exc
        except ValueError as exc:
            db.rollback()
            raise HTTPException(422, str(exc)) from exc
    return {"ok": True}
