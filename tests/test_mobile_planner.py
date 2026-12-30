import unittest
from datetime import date, timedelta
from types import SimpleNamespace

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.database import Base
from app.main import mobile_planner, mobile_shoot_change, mobile_budget_limit
from app.models import (User, Photoset, Festival, FestivalApplication, RehearsalEntry,
                        RehearsalCard, CosplanCard, PhotosetAccess)


class PlannerTest(unittest.TestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        Base.metadata.create_all(engine)
        self.db = Session(engine)
        self.addCleanup(self.db.close)
        self.req = SimpleNamespace(session={"user_id": 1})
        tomorrow = date.today() + timedelta(days=1)
        self.db.add_all([
            User(id=i, username=str(i), email=f"{i}@example.org", password_hash="-") for i in (1, 2)
        ])
        self.db.add_all([
            Photoset(id=1, title="Снег", fandom="А", user_id=1, props_json=[dict(name="Зонт", price=5)]),
            CosplanCard(id=1, user_id=1, character_name="Лис", performance_rehearsal_point="Зал"),
            RehearsalCard(id=1, user_id=1, cosplan_card_id=1),
            RehearsalEntry(user_id=1, cosplan_card_id=1, rehearsal_card_id=1, source_type="leader",
                           entry_date=tomorrow, status="accepted"),
            Festival(id=1, user_id=1, name="Зима", submission_deadline=tomorrow, accepts_applications=True),
            FestivalApplication(festival_id=1, applicant_user_id=1, nomination="Соло", nick="А",
                                nick_transcription="А", character_name="Лис", source_name="А",
                                city="Москва", character_photo_path="private.jpg")
        ])
        self.db.commit()

    def read(self):
        return jsonable_encoder(mobile_planner(self.req, self.db))

    def change(self, **kw):
        revision = self.read()["shoots"][0]["revision"]
        mobile_shoot_change(1, dict(revision=revision, **kw), self.req, self.db)

    def test_sync(self):
        before = self.read()
        self.assertEqual(before["rehearsals"][0]["place"], "Зал")
        self.assertTrue(before["calls"][0]["apply"])
        self.assertEqual(before["applications"][0]["title"], "Зима")
        self.assertNotIn("private.jpg", str(before))
        self.change(action="expense", price="12,50", name="Чай")
        self.change(action="task", name="Позвонить")
        self.change(action="check", index=0, done=True)
        self.change(action="pack", index=0, done=True)
        shot = self.read()["shoots"][0]
        self.assertEqual(shot["costs"]["grand_total"], 17.5)
        self.assertTrue(shot["props"][0]["packed"])
        self.assertTrue(shot["tasks"][0]["done"])
        with self.assertRaises(HTTPException) as err:
            mobile_shoot_change(1, dict(revision=before["shoots"][0]["revision"]), self.req, self.db)
        self.assertEqual(err.exception.status_code, 409)
        with self.assertRaises(HTTPException) as err:
            self.change(action="expense", price="-5", name="Ошибка")
        self.assertEqual(err.exception.status_code, 422)

    def test_budget(self):
        card = self.db.get(CosplanCard, 1)
        card.wig_price, card.wig_currency = 250, "rub"
        card.shoes_price, card.shoes_currency = 10, "USD"
        self.db.commit()
        mobile_budget_limit({"unit": "USD", "price": "30,50"}, self.req, self.db)
        self.assertEqual(self.read()["units"], [
            {"unit": "RUB", "amount": 250, "limit": ""},
            {"unit": "USD", "amount": 10, "limit": "30.50"},
        ])
        mobile_budget_limit({"unit": "USD", "price": ""}, self.req, self.db)
        self.assertEqual(self.read()["units"][1]["limit"], "")

    def test_dates_and_privacy(self):
        from app.main import mobile_bootstrap_api
        card = self.db.get(CosplanCard, 1)
        card.wig_price = 100
        card.project_deadline = date.today() - timedelta(days=1)
        self.db.add(CosplanCard(user_id=1, character_name="Чужая", is_shared_copy=True, wig_price=300))
        self.db.commit()
        self.assertEqual(self.read()["costs"], [])
        self.assertEqual(len(mobile_bootstrap_api(self.req, db=self.db)["cards"]), 1)
        card.project_deadline = date.today() + timedelta(days=8)
        self.db.commit()
        self.assertEqual(self.read()["costs"][0]["amount"], 100)
        mobile_budget_limit(dict(unit="RUB", price="20", start="2027-01-01", end="2027-06-30"), self.req, self.db)
        self.assertEqual(self.read()["periods"]["RUB"], "2027-01-01/2027-06-30")

    def test_access(self):
        self.req.session.clear()
        with self.assertRaises(HTTPException) as err:
            self.read()
        self.assertEqual(err.exception.status_code, 401)
        self.req.session["user_id"] = 2
        for key in ["shoots", "calls", "applications", "rehearsals", "months"]:
            self.assertFalse(self.read()[key])
        with self.assertRaises(HTTPException) as err:
            mobile_shoot_change(1, {}, self.req, self.db)
        self.assertEqual(err.exception.status_code, 404)
        self.db.add(PhotosetAccess(user_id=2, photoset_id=1, added_by_user_id=1))
        self.db.commit()
        self.change(action="task", name="Общая задача")
