import asyncio
import unittest
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.main import profile_update
from app.models import CosplanCard, User, UserOption


class ProfileNickTest(unittest.TestCase):
    def test_first_nick_already_listed_by_partner(self):
        engine = create_engine("sqlite://")
        Base.metadata.create_all(engine)
        with sessionmaker(bind=engine, autoflush=False)() as db:
            user = User(username="login", email="login@mail.ru", password_hash="unused")
            partner = User(username="partner", email="partner@mail.ru", password_hash="unused")
            db.add_all([user, partner])
            db.flush()
            card = CosplanCard(user_id=partner.id, character_name="Hero",
                               coproplayers_json=["login"], coproplayer_nicks_json=["login"])
            db.add(card)
            for value in ("login", "neko"):
                db.add(UserOption(user_id=partner.id, group="coproplayer", value=value))
            db.commit()
            request = Mock(session={}, form=AsyncMock(return_value={
                "username": "login", "cosplay_nick": "@neko", "email": user.email,
            }))
            with patch("app.main.current_user", return_value=user):
                response = asyncio.run(profile_update(request, db))
            self.assertEqual(response.headers["location"], "/profile")
            self.assertEqual(user.cosplay_nick, "neko")
            self.assertEqual(card.coproplayers_json, ["neko"])
            self.assertEqual(card.coproplayer_nicks_json, ["login"])
            self.assertEqual(db.scalars(select(UserOption.value).where(
                UserOption.user_id == partner.id)).all(), ["neko"])

    def test_alias_conflicts(self):
        from app.main import registration_conflict

        engine = create_engine("sqlite://")
        Base.metadata.create_all(engine)
        with sessionmaker(bind=engine, autoflush=False)() as db:
            user = User(username="login", email="login@mail.ru", password_hash="unused")
            db.add_all([user, User(username="partner", cosplay_nick="Нэко",
                                   email="partner@mail.ru", password_hash="unused")])
            db.commit()
            self.assertTrue(registration_conflict(db, "@PARTNER", "new@mail.ru"))
            self.assertTrue(registration_conflict(db, "нэко", "new@mail.ru"))
            self.assertFalse(registration_conflict(db, "Neko", "new@mail.ru"))
            for login, nick, kind in [
                ("Partner", "", "error"),
                ("login", "@НЭКО", "error"),
                ("login", "PARTNER", "error"),
                ("login", "Ne_ko", "warning"),
                ("login", "Luna", "success"),
            ]:
                with self.subTest(login=login, nick=nick):
                    request = Mock(session={}, form=AsyncMock(return_value={
                        "username": login, "cosplay_nick": nick, "email": user.email,
                    }))
                    with patch("app.main.current_user", return_value=user):
                        asyncio.run(profile_update(request, db))
                    self.assertEqual(request.session["flash"]["kind"], kind)
                    db.expire_all()
                    self.assertEqual(user.username, "login")
                    self.assertEqual(user.cosplay_nick, None if kind == "error" else nick)
