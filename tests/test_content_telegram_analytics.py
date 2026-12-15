import os
import tempfile
import unittest
import re
from datetime import date

from sqlalchemy import create_engine, inspect, text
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
)
from app.models import ContentPlanPost  # noqa: E402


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


if __name__ == "__main__":
    unittest.main()
