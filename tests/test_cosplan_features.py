import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace

from app.main import build_card_date_conflicts, normalize_city_label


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


if __name__ == "__main__":
    unittest.main()
