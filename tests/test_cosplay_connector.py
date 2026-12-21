import os
import unittest
from unittest.mock import patch


os.environ.setdefault("SECRET_KEY", "test-only-cosplay-connector")
os.environ.setdefault("COSPLAY_CONNECTOR_BOT_TOKEN", "")

from app import main


class CosplayConnectorTests(unittest.TestCase):
    def tearDown(self) -> None:
        with main.cosplay_connector_media_lock:
            main.cosplay_connector_media_groups.clear()

    def test_vk_connect_instructions_reuse_planner_settings(self) -> None:
        text = main.cosplay_connector_vk_connect_instructions()
        self.assertIn("уже подключены в контент-плане", text)
        self.assertIn("app54760695", text)
        self.assertIn("Отправлять токен в Telegram больше не нужно", text)
        self.assertIn("повторите /vk_connect", text)

    def test_connector_reuses_working_group_from_cospi_settings(self) -> None:
        groups = [
            {"group_id": "10", "owner_id": "-10", "title": "Без токена", "api_token": ""},
            {"group_id": "20", "owner_id": "-20", "title": "Рабочая группа", "api_token": "secret"},
        ]
        with (
            patch.object(main, "get_secret_user_option_value", return_value=""),
            patch.object(main, "get_content_vk_groups", return_value=groups),
        ):
            available = main.cosplay_connector_available_vk_groups(object(), 42)
        self.assertEqual([item["group_id"] for item in available], ["20"])

        selected_json = '{"group_id":"20","title":"Рабочая группа"}'
        with (
            patch.object(main, "get_user_option_value", return_value=selected_json),
            patch.object(main, "cosplay_connector_available_vk_groups", return_value=available),
        ):
            selected = main.cosplay_connector_selected_vk_group(object(), 42)
        self.assertEqual(selected["api_token"], "secret")

    def test_stop_tags_are_normalized_and_matched_exactly(self) -> None:
        tags = main.normalize_cosplay_connector_stop_tags("novk, #Личное  novk invalid/tag")
        self.assertEqual(tags, ["#novk", "#личное"])
        self.assertEqual(
            main.cosplay_connector_matching_stop_tag("Новый пост #ЛИЧНОЕ", tags),
            "#личное",
        )
        self.assertEqual(main.cosplay_connector_matching_stop_tag("Пост #novk2", tags), "")

    def test_stop_tags_are_limited_to_twenty(self) -> None:
        tags = main.normalize_cosplay_connector_stop_tags(" ".join(f"tag{index}" for index in range(30)))
        self.assertEqual(len(tags), 20)

    def test_album_attachments_are_limited_and_keep_media_order(self) -> None:
        posts = [
            {"photo": [{"file_id": f"small-{index}", "width": 10, "height": 10},
                       {"file_id": f"large-{index}", "width": 100, "height": 100}]}
            for index in range(12)
        ]
        with patch.object(
            main,
            "cosplay_connector_upload_vk_photo",
            side_effect=lambda _token, _group, file_id: f"photo-{file_id}",
        ):
            attachments = main.cosplay_connector_vk_attachments(
                "token",
                "123",
                {"_connector_media_items": posts},
            )
        self.assertEqual(len(attachments), 10)
        self.assertEqual(attachments[0], "photo-large-0")
        self.assertEqual(attachments[-1], "photo-large-9")

    def test_media_group_is_flushed_as_one_post(self) -> None:
        update_one = {
            "channel_post": {
                "chat": {"id": -1001, "type": "channel"},
                "media_group_id": "album-1",
                "message_id": 10,
                "photo": [{"file_id": "one"}],
                "caption": "Подпись",
            }
        }
        update_two = {
            "channel_post": {
                "chat": {"id": -1001, "type": "channel"},
                "media_group_id": "album-1",
                "message_id": 11,
                "photo": [{"file_id": "two"}],
            }
        }
        main.cosplay_connector_handle_update(update_one)
        main.cosplay_connector_handle_update(update_two)
        with patch.object(main, "cosplay_connector_relay_channel_post") as relay:
            main.cosplay_connector_flush_media_groups(max_age_seconds=0)
        relay.assert_called_once()
        merged = relay.call_args.args[0]
        self.assertEqual(merged["caption"], "Подпись")
        self.assertEqual(len(merged["_connector_media_items"]), 2)

    def test_direct_album_is_flushed_to_selected_user(self) -> None:
        with main.cosplay_connector_media_lock:
            main.cosplay_connector_media_groups["direct:42:album"] = {
                "created_at": 0.0,
                "direct_user_id": 42,
                "notification_chat_id": "9001",
                "posts": [
                    {"photo": [{"file_id": "one"}], "caption": "Прямая публикация"},
                    {"photo": [{"file_id": "two"}]},
                ],
            }
        with patch.object(main, "cosplay_connector_publish_for_user") as publish:
            main.cosplay_connector_flush_media_groups(max_age_seconds=0)
        publish.assert_called_once()
        self.assertEqual(publish.call_args.args[0], 42)
        self.assertEqual(publish.call_args.kwargs["notification_chat_id"], "9001")
        self.assertEqual(len(publish.call_args.args[1]["_connector_media_items"]), 2)


if __name__ == "__main__":
    unittest.main()
