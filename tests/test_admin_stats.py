import unittest
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app import main
from app.database import Base
from app.models import CosplanCard, User


class AdminStatsTests(unittest.TestCase):
    def test_large_catalogue_bounds_fuzzy_work_and_keeps_spacing_variants(self):
        engine = create_engine("sqlite://")
        Base.metadata.create_all(engine)
        with Session(engine) as db:
            db.add(User(id=1, username="owner", email="owner@example.test", password_hash="unused"))
            names = [f"a{i:03}" for i in range(240)] + ["Звёздный путь", "ЗВЕЗДНЫЙПУТЬ"]
            db.add_all(CosplanCard(user_id=1, character_name=name) for name in names)
            db.flush()
            with patch.object(main, "SequenceMatcher", wraps=main.SequenceMatcher) as matcher:
                stats = main.build_admin_dashboard_stats(db)
            self.assertLessEqual(matcher.call_count, 120 * 119)
            top = stats["cosplan_top_character_rows"][0]
            self.assertEqual((top["count"], top["variants"]), (2, 2))

    def test_export_reuses_dashboard_stats(self):
        with patch.object(main, "NETWORK_CACHE", {}), patch.object(
            main, "build_admin_dashboard_stats", return_value={}
        ) as build, patch.object(main, "current_user", return_value=object()), patch.object(
            main, "is_primary_admin_user", return_value=True
        ):
            db = object()
            main.cached_admin_dashboard_stats(db)
            self.assertEqual(main.admin_export_stats_csv(object(), db).status_code, 200)
            build.assert_called_once_with(db)
