import os
import tempfile
import unittest
from unittest.mock import patch
import re
import asyncio
from datetime import date

from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.orm import Session
from sqlalchemy.schema import CreateTable


_database_file = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
_database_file.close()
os.environ.setdefault("DATABASE_URL", f"sqlite:///{_database_file.name}")
os.environ.setdefault("SECRET_KEY", "test-only-content-telegram-analytics")

from app.main import (  # noqa: E402
    content_temperature_for_posts,
    extract_telegram_public_channel_subscribers,
    parse_telegram_compact_count,
    parse_telegram_public_channel_posts_from_html,
    migrate_content_plan_publish_date_nullable,
    normalize_telegram_phone,
    run_content_telegram_async,
    build_content_telegram_analytics,
    encode_content_telegram_channel_value,
    CONTENT_TELEGRAM_CHANNEL_GROUP,
    CONTENT_TELEGRAM_MTPROTO_API_HASH_GROUP,
    CONTENT_TELEGRAM_MTPROTO_API_ID_GROUP,
    CONTENT_TELEGRAM_MTPROTO_SESSION_GROUP,
    set_secret_user_option_value,
    sync_content_telegram_mtproto_posts_for_user_with_report,
)
from app.models import ContentChannelPost, ContentPlanPost, ContentTgstatSnapshot, User, UserOption  # noqa: E402


class ContentTelegramAnalyticsTests(unittest.TestCase):
    def test_compact_telegram_counts(self) -> None:
        self.assertEqual(parse_telegram_compact_count("1.2K"), 1200)
        self.assertEqual(parse_telegram_compact_count("3,4К"), 3400)
        self.assertEqual(parse_telegram_compact_count("2M"), 2_000_000)
        self.assertIsNone(parse_telegram_compact_count("—"))

    def test_public_page_metrics_are_parsed(self) -> None:
        html = """
        <div class="tgme_channel_info_counter">
          <span class="counter_value">12.5K</span><span class="counter_type">subscribers</span>
        </div>
        <div class="tgme_widget_message" data-post="demo/42">
          <time datetime="2026-12-15T12:00:00+00:00"></time>
          <div class="tgme_widget_message_text js-message_text">Новый образ</div>
          <span class="tgme_widget_message_views">1.2K</span>
          <span class="tgme_reaction_count">20</span>
          <span class="tgme_reaction_count">5</span>
        </div>
        """

        posts = parse_telegram_public_channel_posts_from_html(html)

        self.assertEqual(extract_telegram_public_channel_subscribers(html), 12_500)
        self.assertEqual(len(posts), 1)
        self.assertEqual(posts[0]["views_count"], 1200)
        self.assertEqual(posts[0]["reactions_count"], 25)

    def test_temperature_thresholds(self) -> None:
        self.assertEqual(content_temperature_for_posts(0)["key"], "silent")
        self.assertEqual(content_temperature_for_posts(1)["key"], "cool")
        self.assertEqual(content_temperature_for_posts(4)["key"], "comfortable")
        self.assertEqual(content_temperature_for_posts(9)["key"], "comfortable")
        self.assertEqual(content_temperature_for_posts(10)["key"], "hot")

    def test_existing_content_table_allows_undated_drafts_after_migration(self) -> None:
        test_engine = create_engine("sqlite:///:memory:")
        create_sql = str(CreateTable(ContentPlanPost.__table__).compile(test_engine))
        required_date_sql = re.sub(
            r"publish_date DATE(?! NOT NULL)",
            "publish_date DATE NOT NULL",
            create_sql,
            count=1,
        )
        with test_engine.begin() as connection:
            connection.execute(text(required_date_sql))
            connection.execute(
                ContentPlanPost.__table__.insert().values(
                    user_id=1,
                    title="Старый черновик",
                    publish_date=date(2026, 12, 16),
                    rubric="Тест",
                    status="draft",
                )
            )
            self.assertTrue(migrate_content_plan_publish_date_nullable(connection))
            connection.execute(
                ContentPlanPost.__table__.insert().values(
                    user_id=1,
                    title="Новый черновик без даты",
                    publish_date=None,
                    rubric="Тест",
                    status="draft",
                )
            )

        columns = {column["name"]: column for column in inspect(test_engine).get_columns("content_plan_posts")}
        self.assertTrue(columns["publish_date"]["nullable"])
        with test_engine.connect() as connection:
            rows = connection.execute(
                text("SELECT title, publish_date FROM content_plan_posts ORDER BY id")
            ).all()
        self.assertEqual(rows[0][0], "Старый черновик")
        self.assertIsNone(rows[1][1])

    def test_mtproto_phone_and_async_bridge(self) -> None:
        self.assertEqual(normalize_telegram_phone("8 (999) 123-45-67"), "+79991234567")
        self.assertEqual(normalize_telegram_phone("+7 999 123-45-67"), "+79991234567")
        self.assertEqual(normalize_telegram_phone("123"), "")

        async def sample() -> int:
            return 42

        async def inside_running_loop() -> int:
            return run_content_telegram_async(sample)

        self.assertEqual(asyncio.run(inside_running_loop()), 42)

    def test_extended_rates_use_mtproto_metrics(self) -> None:
        test_engine = create_engine("sqlite:///:memory:")
        for table in (User.__table__, UserOption.__table__, ContentChannelPost.__table__, ContentTgstatSnapshot.__table__):
            table.create(test_engine, checkfirst=True)
        with Session(test_engine) as db:
            user = User(username="analytics", email="analytics@example.test", password_hash="test")
            db.add(user)
            db.flush()
            db.add(
                UserOption(
                    user_id=user.id,
                    group=CONTENT_TELEGRAM_CHANNEL_GROUP,
                    value=encode_content_telegram_channel_value("Канал", "@demo"),
                )
            )
            db.add(
                ContentChannelPost(
                    user_id=user.id,
                    platform="telegram",
                    chat_id="@demo",
                    chat_title="Канал",
                    message_id="1",
                    message_text="Пост",
                    published_at=__import__("datetime").datetime.utcnow(),
                    views_count=1000,
                    reactions_count=50,
                    forwards_count=20,
                    comments_count=10,
                    subscribers_count=2000,
                )
            )
            db.add(
                ContentTgstatSnapshot(
                    user_id=user.id,
                    channel_id="@demo",
                    stat_json={
                        "peer_type": "channel",
                        "participants_count": 2500,
                        "avg_post_reach": 1500,
                        "err_percent": 60.0,
                        "er_percent": 7.0,
                    },
                )
            )
            db.commit()
            analytics = build_content_telegram_analytics(db, user)

        self.assertAlmostEqual(analytics["love_rate"], 2.0)
        self.assertAlmostEqual(analytics["view_rate"], 60.0)
        self.assertAlmostEqual(analytics["channels"][0]["engagement_rate"], 7.0)
        self.assertTrue(analytics["channels"][0]["tgstat_source_active"])
        self.assertAlmostEqual(analytics["reaction_view_rate"], 5.0)
        self.assertAlmostEqual(analytics["forward_rate"], 2.0)
        self.assertAlmostEqual(analytics["comment_rate"], 1.0)

    def test_mtproto_sync_persists_extended_metrics(self) -> None:
        test_engine = create_engine("sqlite:///:memory:")
        for table in (User.__table__, UserOption.__table__, ContentChannelPost.__table__):
            table.create(test_engine, checkfirst=True)
        with Session(test_engine) as db:
            user = User(username="sync", email="sync@example.test", password_hash="test")
            db.add(user)
            db.flush()
            set_secret_user_option_value(db, user.id, CONTENT_TELEGRAM_MTPROTO_API_ID_GROUP, "12345")
            set_secret_user_option_value(db, user.id, CONTENT_TELEGRAM_MTPROTO_API_HASH_GROUP, "a" * 32)
            set_secret_user_option_value(db, user.id, CONTENT_TELEGRAM_MTPROTO_SESSION_GROUP, "session")
            db.commit()

            async def fake_collect(*_args, **_kwargs):
                return [{
                    "chat_id": "@demo", "chat_title": "Канал", "message_id": "7",
                    "message_text": "Пост", "published_at": __import__("datetime").datetime.utcnow(),
                    "views_count": 100, "reactions_count": 8, "forwards_count": 4,
                    "comments_count": 2, "subscribers_count": 500,
                }]

            report = {}
            with patch("app.main.collect_content_telegram_mtproto_posts", side_effect=fake_collect):
                changed = sync_content_telegram_mtproto_posts_for_user_with_report(
                    db, user.id, [{"chat_id": "@demo", "title": "Канал"}], report
                )
            db.commit()
            saved = db.execute(select(ContentChannelPost)).scalar_one()

        self.assertTrue(changed)
        self.assertEqual(report["mtproto_posts"], 1)
        self.assertEqual(saved.views_count, 100)
        self.assertEqual(saved.forwards_count, 4)
        self.assertEqual(saved.comments_count, 2)


if __name__ == "__main__":
    unittest.main()
