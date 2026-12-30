import asyncio
import unittest
from datetime import date
from unittest.mock import patch
from fastapi import HTTPException
from starlette.datastructures import FormData
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from app import main as m
from app.database import Base
from app.models import User, ContentPlanPost
from app.mobile_workspace import draft_snapshot, draft_update

class MobileDraftTest(unittest.TestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        Base.metadata.create_all(engine)
        self.db = Session(engine)
        self.addCleanup(self.db.close)
        self.db.add_all([User(id=i, username=f"test{i}", email=f"{i}@example.org", password_hash="-") for i in (1,2)])
        self.db.add_all([
            ContentPlanPost(id=1,user_id=1,title="Тестовый черновик",rubric="Тест",status="draft",
                description="Пример",telegram_body_html="<b>Пример</b>",telegram_photos_json=["/media/example.png"],publish_date=date(2027,1,5),publish_time="12:00"),
            ContentPlanPost(id=2,user_id=2,title="Чужой",rubric="Тест",status="draft"),
            ContentPlanPost(id=3,user_id=1,title="Совместный",rubric="Тест",status="draft",shared_pair_id="pair"),
            ContentPlanPost(id=4,user_id=1,title="Запланированный",rubric="Тест",status="plan")])
        self.db.commit()
        self.user = self.db.get(User,1)
        p = patch.object(m,'user_has_content_plan_access',return_value=True);p.start();self.addCleanup(p.stop)
    def action(self, id, action, fields):
        return asyncio.run(draft_update(m,self.db,self.user,FormData(fields),action,id))
    def test_edit_and_delete_preserve_media_and_conflict(self):
        original = draft_snapshot(self.db.get(ContentPlanPost,1))
        self.action(1,'draft-edit',dict(id='1',title='Новое название',body=original['edit_body'],rubric=original['rubric'],
            publish_date='2027-01-05',publish_time='12:00',revision=original['revision']))
        self.db.commit()
        post=self.db.get(ContentPlanPost,1)
        self.assertEqual(post.title,'Новое название')
        self.assertEqual(post.telegram_body_html,'<b>Пример</b>')
        self.assertEqual(post.telegram_photos_json,['/media/example.png'])
        self.assertEqual(post.status,'draft')
        self.assertEqual(post.publish_time,'12:00')
        with self.assertRaises(HTTPException) as err:
            self.action(1,'draft-delete',dict(revision=original['revision']))
        self.assertEqual(err.exception.status_code,409)
        self.action(1,'draft-delete',dict(revision=draft_snapshot(post)['revision']))
        self.db.commit();self.assertIsNone(self.db.get(ContentPlanPost,1))
    def test_other_or_not_draft_rejected(self):
        for ident,code in [(2,404),(3,409),(4,404)]:
            post=self.db.get(ContentPlanPost,ident)
            with self.assertRaises(HTTPException) as err:
                self.action(ident,'draft-delete',dict(revision=draft_snapshot(post)['revision']))
            self.assertEqual(err.exception.status_code,code)
            self.assertIsNotNone(self.db.get(ContentPlanPost,ident))
    def test_access(self):
        with patch.object(m,'user_has_content_plan_access',return_value=False):
            with self.assertRaises(HTTPException) as err:
                self.action(1,'draft-delete',dict(revision='-'))
            self.assertEqual(err.exception.status_code,403)
if __name__ == '__main__':unittest.main()
