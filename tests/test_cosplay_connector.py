import os
import unittest
from unittest.mock import MagicMock, patch


os.environ.setdefault("SECRET_KEY", "test-only-cosplay-connector")
os.environ.setdefault("COSPLAY_CONNECTOR_BOT_TOKEN", "")

from app import main


class CosplayConnectorTests(unittest.TestCase):
    def test_vk_refresh_rotates_both_tokens(self) -> None:
        db = MagicMock()
        row = db.execute.return_value.scalar_one_or_none.return_value
        row.id = 10
        row.value = main.encrypt_secret_option_value(
            main.connector_vk_refresh_credentials({"refresh_token": "old-refresh"}, "device")
        )
        db.execute.return_value.rowcount = 1
        response = MagicMock(status_code=200)
        response.json.return_value = {
            "access_token": "new-access", "refresh_token": "new-refresh",
            "state": "test-state", "expires_in": 3600,
        }
        with (
            patch.object(main.secrets, "token_urlsafe", return_value="test-state"),
            patch.object(main.requests, "post", return_value=response) as post,
            patch.object(main, "set_secret_user_option_value") as save,
        ):
            self.assertEqual(main.cosplay_connector_refresh_vk_token(db, 42, "old", force=True), "new-access")
        self.assertEqual(post.call_args.kwargs["data"], {"refresh_token": "old-refresh"})
        self.assertEqual(post.call_args.kwargs["params"]["device_id"], "device")
        stored = db.execute.call_args.args[0].compile().params["value"]
        self.assertIn("new-refresh", main.decrypt_secret_option_value(stored))
        save.assert_called_once_with(db, 42, main.CONNECTOR_VK_TOKEN_GROUP, "new-access")
        db.commit.assert_called_once()

    def test_automatic_vk_publish_retries_auth_error_or_notifies_owner(self) -> None:
        for refresh_ok in (True, False):
            with (
                self.subTest(refresh_ok=refresh_ok),
                patch.object(main, "SessionLocal"),
                patch.object(main, "user_has_premium_status", return_value=True),
                patch.object(main, "cosplay_connector_selected_vk_group", return_value={"api_token": "old", "group_id": "3"}),
                patch.object(main, "get_user_option_value", return_value="9001"),
                patch.object(main, "cosplay_connector_vk_attachments", return_value=[]),
                patch.object(main, "vk_content_api_call", side_effect=[RuntimeError("[код 5] expired"), {"post_id": 17}]) as api,
                patch.object(main, "cosplay_connector_refresh_vk_token", side_effect=[
                    "old", "new" if refresh_ok else main.ConnectorVkRefreshError("Войдите через /vk_connect."),
                ]) as refresh,
                patch.object(main, "cosplay_connector_send") as send,
            ):
                self.assertEqual(main.cosplay_connector_publish_for_user(42, {"text": "Пост"}), refresh_ok)
                self.assertTrue(refresh.call_args.kwargs["force"])
                self.assertEqual(send.call_args.args[0], "9001")
                if refresh_ok:
                    self.assertEqual([call.args[0] for call in api.call_args_list], ["old", "new"])
                else:
                    api.assert_called_once()
                    self.assertIn("Автопубликация в VK не состоялась", send.call_args.args[1])

    def test_vk_code_is_an_alternative_to_premium_only_when_enabled(self) -> None:
        from types import SimpleNamespace

        with (
            patch.object(main, "user_has_premium_status", return_value=False),
            patch.object(main, "get_user_option_value", return_value="1"),
            patch.object(main, "CONNECTOR_VK_ACCESS_WORD", "связка"),
        ):
            self.assertTrue(main.cosplay_connector_has_vk_access(object(), SimpleNamespace(id=42)))
        with (
            patch.object(main, "user_has_premium_status", return_value=False),
            patch.object(main, "get_user_option_value", return_value="1"),
            patch.object(main, "CONNECTOR_VK_ACCESS_WORD", ""),
        ):
            self.assertFalse(main.cosplay_connector_has_vk_access(object(), SimpleNamespace(id=42)))

    def tearDown(self) -> None:
        with main.cosplay_connector_media_lock:
            main.cosplay_connector_media_groups.clear()

    def test_vk_connect_instructions_request_personal_token(self) -> None:
        text = main.cosplay_connector_vk_connect_instructions()
        self.assertIn("персональный", text)
        self.assertIn("app54760695", text)
        self.assertIn("Токен отправлять в Telegram не нужно", text)
        self.assertIn("повторите /vk_connect", text)

    def test_help_exposes_manual_vk_retry_button(self) -> None:
        help_text = main.cosplay_connector_help_text()
        self.assertIn("/send_vk", help_text)
        self.assertIn("повторно отправить пост Telegram в VK", help_text)

    def test_connector_requires_explicit_mini_app_binding(self) -> None:
        with (
            patch.object(main, "get_user_option_value", return_value='{"group_id":"20"}') as group,
            patch.object(main, "get_secret_user_option_value", return_value="secret"),
        ):
            self.assertEqual(main.cosplay_connector_selected_vk_group(object(), 42), {})
            group.return_value = '{"group_id":"20","vk_user_id":"123"}'
            selected = main.cosplay_connector_selected_vk_group(object(), 42)
        self.assertEqual(selected["api_token"], "secret")

    def test_connector_rejects_token_from_another_vk_user(self) -> None:
        with patch.object(main, "vk_content_api_call", return_value=[{"id": 99}]) as api:
            with self.assertRaisesRegex(RuntimeError, "ID токена: 99.*«Коспи»: 42"):
                main.validate_vk_connector_user_token("token", expected_vk_user_id="42", group_id=20)
        api.assert_called_once_with("token", "users.get")

    def test_connector_distinguishes_missing_token_owner_from_mismatched_user(self) -> None:
        for response in ([], [{}], [{"id": -20}]):
            with self.subTest(response=response), patch.object(main, "vk_content_api_call", return_value=response):
                with self.assertRaisesRegex(RuntimeError, "VK не вернул ID владельца токена"):
                    main.validate_vk_connector_user_token("token", expected_vk_user_id="42", group_id=20)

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

    def test_vk_pull_preview_uses_first_words(self) -> None:
        post = {"text": "Раз два три четыре пять шесть семь восемь девять десять"}
        self.assertEqual(
            main.cosplay_connector_post_preview(post),
            "Раз два три четыре пять шесть семь восемь девять…",
        )
        self.assertEqual(
            main.cosplay_connector_post_preview({"attachments": [{"type": "photo"}]}),
            "Пост без текста · медиа: 1",
        )

    def test_vk_pull_read_token_never_falls_back_to_group_token(self) -> None:
        with (
            patch.object(main, "cosplay_connector_selected_vk_group", return_value={}),
            patch.object(main, "get_secret_user_option_value", return_value=""),
            patch.object(main, "CONTENT_VK_SERVICE_TOKEN", ""),
            patch.object(main, "VK_API_TOKEN", "server-read-token"),
        ):
            self.assertEqual(main.cosplay_connector_vk_read_token(object(), 42), "server-read-token")
        with (
            patch.object(main, "cosplay_connector_selected_vk_group", return_value={}),
            patch.object(main, "get_secret_user_option_value", return_value=""),
            patch.object(main, "CONTENT_VK_SERVICE_TOKEN", ""),
            patch.object(main, "VK_API_TOKEN", ""),
        ):
            self.assertEqual(main.cosplay_connector_vk_read_token(object(), 42), "")

    def test_vk_pull_selects_largest_photo(self) -> None:
        photo = {
            "sizes": [
                {"width": 100, "height": 100, "url": "small"},
                {"width": 1920, "height": 1080, "url": "large"},
            ]
        }
        self.assertEqual(main.cosplay_connector_largest_photo_url(photo), "large")

    def test_vk_pull_builds_photo_media_and_fallback_links(self) -> None:
        post = {
            "attachments": [
                {"type": "photo", "photo": {"sizes": [{"width": 10, "height": 10, "url": "photo-url"}]}},
                {"type": "video", "video": {"owner_id": -1, "id": 2}},
                {"type": "link", "link": {"url": "https://example.test"}},
            ]
        }
        with patch.object(main, "cosplay_connector_vk_video_media", return_value=("", "https://vk.ru/video-1_2")):
            media, links = main.cosplay_connector_vk_post_media(post, "token")
        self.assertEqual(media, [{"type": "photo", "media": "photo-url"}])
        self.assertEqual(links, ["https://vk.ru/video-1_2", "https://example.test"])

    def test_vk_pull_splits_long_telegram_text(self) -> None:
        chunks = main.cosplay_connector_text_chunks("слово " * 1500)
        self.assertGreater(len(chunks), 1)
        self.assertTrue(all(0 < len(chunk) <= 4096 for chunk in chunks))
        self.assertEqual(" ".join(chunks).split(), ("слово " * 1500).split())

    def test_album_attachments_are_limited_and_keep_media_order(self) -> None:
        posts = [
            {"photo": [{"file_id": f"small-{index}", "width": 10, "height": 10},
                       {"file_id": f"large-{index}", "width": 100, "height": 100}]}
            for index in range(12)
        ]
        with patch.object(
            main,
            "cosplay_connector_upload_vk_photo",
            side_effect=lambda _token, _group, file_id, **_kwargs: f"photo-{file_id}",
        ):
            attachments = main.cosplay_connector_vk_attachments(
                "token",
                "123",
                {"_connector_media_items": posts},
            )
        self.assertEqual(len(attachments), 10)
        self.assertEqual(attachments[0], "photo-large-0")
        self.assertEqual(attachments[-1], "photo-large-9")

    def test_photo_upload_preserves_vk_method_error(self) -> None:
        message = "VK API (photos.getWallUploadServer) [код 27]: Group authorization failed"
        with (
            patch.object(main, "vk_content_api_call", side_effect=RuntimeError(message)) as api,
            patch.object(main, "cosplay_connector_download_file", return_value=("photo.jpg", b"image", "image/jpeg")),
        ):
            with self.assertRaisesRegex(RuntimeError, "Group authorization failed"):
                main.cosplay_connector_upload_vk_photo("bound-token", "123", "tg-file")
        api.assert_called_once_with("bound-token", "photos.getWallUploadServer", {"group_id": "123"})

    def test_photo_upload_uses_bound_token_for_both_methods(self) -> None:
        from unittest.mock import Mock

        response = Mock(ok=True)
        response.json.return_value = {"server": 1, "photo": ["image"], "hash": "hash"}
        with (
            patch.object(main, "vk_content_api_call", side_effect=[
                {"upload_url": "https://upload.test"},
                [{"owner_id": -123, "id": 77, "access_key": "key"}],
            ]) as api,
            patch.object(main, "cosplay_connector_download_file", return_value=("photo.jpg", b"image", "image/jpeg")),
            patch.object(main.requests, "post", return_value=response),
        ):
            attachment = main.cosplay_connector_upload_vk_photo("bound-token", "123", "tg-file")
        self.assertEqual(attachment, "photo-123_77_key")
        self.assertEqual([call.args[:2] for call in api.call_args_list], [
            ("bound-token", "photos.getWallUploadServer"), ("bound-token", "photos.saveWallPhoto"),
        ])
        self.assertEqual(api.call_args.args[2]["photo"], '["image"]')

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
        with patch.object(main, "cosplay_connector_schedule_crosspost") as schedule:
            main.cosplay_connector_flush_media_groups(max_age_seconds=0)
        schedule.assert_called_once()
        merged = schedule.call_args.args[0]
        self.assertEqual(merged["caption"], "Подпись")
        self.assertEqual(len(merged["_connector_media_items"]), 2)

    def test_crosspost_queue_key_groups_album_items(self) -> None:
        first = {"chat": {"id": -1001}, "message_id": 10, "media_group_id": "album-1"}
        second = {"chat": {"id": -1001}, "message_id": 11, "media_group_id": "album-1"}
        self.assertEqual(
            main.cosplay_connector_crosspost_source_key(first),
            main.cosplay_connector_crosspost_source_key(second),
        )

    def test_crosspost_delay_is_at_least_five_minutes(self) -> None:
        self.assertGreaterEqual(main.COSPLAY_CONNECTOR_CROSSPOST_DELAY_SECONDS, 300)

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
