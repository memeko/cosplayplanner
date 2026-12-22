import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.main import (
    build_card_date_conflicts,
    create_quick_coproplayer_card,
    normalize_city_label,
)
from app.models import CosplanCard, User


class CosplanFeatureTests(unittest.TestCase):
    def test_date_conflicts_compare_complete_calendar_date(self) -> None:
        card = SimpleNamespace(
            id=1,
            planned_festivals_json=[],
            photoset_date=date(2026, 5, 10),
            is_shared_copy=False,
        )
        next_year_festival = SimpleNamespace(
            name="Тогучи",
            event_date=date(2027, 1, 10),
            is_going=True,
        )

        self.assertEqual(build_card_date_conflicts([card], [card], [next_year_festival]), {})

    def test_date_conflicts_still_report_exact_same_day(self) -> None:
        card = SimpleNamespace(
            id=2,
            planned_festivals_json=[],
            photoset_date=date(2026, 5, 10),
            is_shared_copy=False,
        )
        same_day_festival = SimpleNamespace(
            name="Тогучи",
            event_date=date(2026, 5, 10),
            is_going=True,
        )

        warnings = build_card_date_conflicts([card], [card], [same_day_festival])
        self.assertIn("2026-05-10", warnings[2][0])

    def test_city_names_are_capitalized_without_losing_separators(self) -> None:
        self.assertEqual(normalize_city_label("  москва "), "Москва")
        self.assertEqual(normalize_city_label("санкт-петербург"), "Санкт-Петербург")
        self.assertEqual(normalize_city_label("ростов-на-дону"), "Ростов-На-Дону")

    def test_project_pager_only_collects_sections_after_navigation(self) -> None:
        template = Path("app/templates/cosplan_detail.html").read_text(encoding="utf-8")
        self.assertIn(".cosplan-section-pager ~ section.box", template)

    def test_quick_coproplayer_card_is_saved_as_incomplete_draft(self) -> None:
        engine = create_engine("sqlite:///:memory:")
        Base.metadata.create_all(engine)
        session = sessionmaker(bind=engine)()
        try:
            user = User(username="owner", email="owner@example.test", password_hash="unused")
            session.add(user)
            session.commit()
            session.refresh(user)

            created = create_quick_coproplayer_card(
                session,
                user,
                title="  Юдзи   Итадори  ",
                coproplayer="@megumi",
            )
            persisted = session.execute(select(CosplanCard).where(CosplanCard.id == created.id)).scalar_one()

            self.assertEqual(persisted.character_name, "Юдзи Итадори")
            self.assertEqual(persisted.plan_type, "personal")
            self.assertTrue(persisted.is_quick_draft)
            self.assertEqual(persisted.coproplayer_nicks_json, ["megumi"])
        finally:
            session.close()
            engine.dispose()

    def test_coproplayer_board_has_hide_restore_and_inline_add_controls(self) -> None:
        template = Path("app/templates/cosplan_coproplayers.html").read_text(encoding="utf-8")
        self.assertIn("/cosplan/coproplayers/quick", template)
        self.assertIn("Скрытые карточки", template)
        self.assertIn("Скрытые сокосплееры", template)
        self.assertIn("/cosplan/coproplayers/visibility", template)
        self.assertIn("coproplayer-pagination", template)
        self.assertIn("<ul class=\"coproplayer-card-list\">", template)
        self.assertIn("coproplayer-hidden-count", template)
        self.assertIn("status=hidden&q=", template)
        self.assertIn("coproplayer-project-completed", template)
        self.assertIn("coproplayer-project-hidden", template)
        self.assertIn("/visibility", template)
        self.assertNotIn(">+ Карточка</a>", template)
        self.assertNotIn("Перенести к", template)
        self.assertNotIn("/move", template)

    def test_cosplan_list_has_draft_and_photoset_filters(self) -> None:
        template = Path("app/templates/cosplan_list.html").read_text(encoding="utf-8")
        self.assertIn("plan_filter=needs_details", template)
        self.assertIn("Требует заполнения", template)
        self.assertIn("plan_filter=no_photoset", template)
        self.assertIn("Без фотосета", template)

    def test_coproplayer_fields_are_in_the_main_form_section(self) -> None:
        template = Path("app/templates/cosplan_form.html").read_text(encoding="utf-8")
        main_section = template.index('<section class="box">', template.index('<form method="post"'))
        costume_section = template.index('<section class="box personal-card-section">', main_section)
        coproplayer_fields = template.index('id="coproplayer_rows"')

        self.assertLess(main_section, coproplayer_fields)
        self.assertLess(coproplayer_fields, costume_section)
        self.assertEqual(template.count('id="coproplayer_rows"'), 1)

    def test_owner_cannot_be_added_as_own_coproplayer(self) -> None:
        engine = create_engine("sqlite:///:memory:")
        Base.metadata.create_all(engine)
        session = sessionmaker(bind=engine)()
        try:
            user = User(username="owner", email="owner@example.test", password_hash="unused")
            session.add(user)
            session.commit()
            session.refresh(user)
            with self.assertRaisesRegex(ValueError, "Нельзя добавить себя"):
                create_quick_coproplayer_card(session, user, title="Тест", coproplayer="@owner")
        finally:
            session.close()
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
