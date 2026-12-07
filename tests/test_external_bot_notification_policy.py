import os
import tempfile
import unittest


_database_file = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
_database_file.close()
os.environ.setdefault("DATABASE_URL", f"sqlite:///{_database_file.name}")
os.environ.setdefault("SECRET_KEY", "test-only-external-notification-policy")

from app.main import (  # noqa: E402
    is_external_bot_eligible_notification,
    is_telegram_eligible_notification,
)


class ExternalBotNotificationPolicyTests(unittest.TestCase):
    def test_cosplay2_status_change_is_sent_to_telegram_and_vk(self) -> None:
        message = "🎭 Cosplay2: статус заявки №42 «Дефиле» изменился: Проверка → Принята."

        self.assertTrue(is_telegram_eligible_notification(message))
        self.assertTrue(is_external_bot_eligible_notification(message))

    def test_cosplay2_new_application_is_sent_to_telegram_and_vk(self) -> None:
        message = "🎭 Cosplay2: заявка №42 «Дефиле» — Принята."

        self.assertTrue(is_telegram_eligible_notification(message))
        self.assertTrue(is_external_bot_eligible_notification(message))

    def test_unrelated_internal_notification_remains_filtered(self) -> None:
        self.assertFalse(is_external_bot_eligible_notification("Обычное внутреннее уведомление"))


if __name__ == "__main__":
    unittest.main()
