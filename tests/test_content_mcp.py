import asyncio
import hashlib
import json
import os
import tempfile
import unittest
from datetime import date, timedelta

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request


_database_file = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
_database_file.close()
os.environ.setdefault("DATABASE_URL", f"sqlite:///{_database_file.name}")
os.environ.setdefault("SECRET_KEY", "test-only-content-mcp")

from app.database import Base  # noqa: E402
from app.main import (  # noqa: E402
    CONTENT_MCP_TOKEN_HASH_GROUP,
    CONTENT_MCP_SCOPE,
    APP_BASE_URL,
    content_mcp_authorization_server_metadata,
    content_mcp_endpoint,
    content_mcp_protected_resource_metadata,
    content_mcp_sign_payload,
    app,
)
from app.models import ContentPlanPost, FestivalNotification, HomeNews, User, UserOption  # noqa: E402


def mcp_request(token: str, payload: dict) -> Request:
    body = json.dumps(payload).encode("utf-8")
    delivered = False

    async def receive():
        nonlocal delivered
        if delivered:
            return {"type": "http.disconnect"}
        delivered = True
        return {"type": "http.request", "body": body, "more_body": False}

    return Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/mcp",
            "query_string": b"",
            "headers": [(b"authorization", f"Bearer {token}".encode("ascii"))],
        },
        receive=receive,
    )


class ContentMcpTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = create_engine("sqlite:///:memory:")
        Base.metadata.create_all(self.engine)
        self.session = sessionmaker(bind=self.engine)()
        self.user = User(
            username="mcp-owner",
            email="mcp@example.test",
            password_hash="unused",
        )
        self.session.add(self.user)
        self.session.flush()
        self.token = "cpmcp_test-token"
        self.session.add(
            UserOption(
                user_id=self.user.id,
                group=CONTENT_MCP_TOKEN_HASH_GROUP,
                value=hashlib.sha256(self.token.encode("utf-8")).hexdigest(),
            )
        )
        self.session.commit()

    def tearDown(self) -> None:
        self.session.close()
        self.engine.dispose()

    def call(self, payload: dict, token: str | None = None):
        request = mcp_request(token or self.token, payload)
        return asyncio.run(content_mcp_endpoint(request, self.session))

    def test_lists_draft_creation_tool(self) -> None:
        response = self.call({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        payload = json.loads(response.body)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            [tool["name"] for tool in payload["result"]["tools"]],
            [
                "create_content_draft",
                "create_cosplan_card",
                "search_cosplan_cards",
                "create_festival_card",
                "search_festival_cards",
                "get_home_feed",
                "get_notifications",
                "get_post_ideas",
            ],
        )

    def test_creates_sanitized_warehouse_draft(self) -> None:
        response = self.call(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "create_content_draft",
                    "arguments": {
                        "title": "Новый пост",
                        "body": "<b>Текст</b><script>alert(1)</script>",
                        "rubric": "Бэкстейдж",
                        "publish_date": "2026-12-20",
                        "publish_time": "18:30",
                        "media_urls": ["https://example.test/photo.jpg", "file:///secret"],
                    },
                },
            }
        )
        payload = json.loads(response.body)
        post = self.session.execute(select(ContentPlanPost)).scalar_one()

        self.assertFalse(payload["result"]["isError"])
        self.assertEqual(post.status, "draft")
        self.assertEqual(post.title, "Новый пост")
        self.assertNotIn("<script>", post.telegram_body_html)
        self.assertEqual(post.telegram_photos_json, ["https://example.test/photo.jpg"])

    def test_rejects_invalid_token(self) -> None:
        response = self.call({"jsonrpc": "2.0", "id": 3, "method": "ping"}, token="wrong")
        self.assertEqual(response.status_code, 401)
        self.assertIn(
            f'resource_metadata="{APP_BASE_URL}/.well-known/oauth-protected-resource/mcp"',
            response.headers["www-authenticate"],
        )

    def test_creates_and_finds_cosplan_card(self) -> None:
        create_response = self.call(
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "create_cosplan_card",
                    "arguments": {
                        "character_name": "Фрирен",
                        "fandom": "Sousou no Frieren",
                        "notes": "Зимний образ",
                        "planned_festivals": ["Фандом Фест"],
                        "reference_urls": ["https://example.test/frieren.jpg"],
                    },
                },
            }
        )
        created = json.loads(create_response.body)["result"]["structuredContent"]
        search_response = self.call(
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "search_cosplan_cards", "arguments": {"query": "frieren"}},
            }
        )
        found = json.loads(search_response.body)["result"]["structuredContent"]

        self.assertEqual(created["character_name"], "Фрирен")
        self.assertEqual(found["count"], 1)
        self.assertEqual(found["items"][0]["id"], created["id"])

    def test_creates_and_finds_personal_festival_card(self) -> None:
        create_response = self.call(
            {
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "create_festival_card",
                    "arguments": {
                        "name": "Фандом Фест 2027",
                        "city": "Москва",
                        "event_date": "2027-06-10",
                        "event_end_date": "2027-06-11",
                        "submission_deadline": "2027-05-01",
                        "is_going": True,
                    },
                },
            }
        )
        created = json.loads(create_response.body)["result"]["structuredContent"]
        search_response = self.call(
            {
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": {
                    "name": "search_festival_cards",
                    "arguments": {"scope": "mine", "query": "фандом", "days": 3650},
                },
            }
        )
        found = json.loads(search_response.body)["result"]["structuredContent"]

        self.assertEqual(created["city"], "Москва")
        self.assertEqual(found["count"], 1)
        self.assertEqual(found["items"][0]["id"], created["id"])

    def test_reads_home_notifications_and_post_ideas(self) -> None:
        tomorrow = date.today() + timedelta(days=1)
        self.session.add(HomeNews(author_id=self.user.id, body="Обновление главной"))
        self.session.add(
            FestivalNotification(
                user_id=self.user.id,
                from_user_id=None,
                message="Проверить дедлайн заявки",
                is_read=False,
            )
        )
        self.session.add(
            ContentPlanPost(
                user_id=self.user.id,
                title="Запланированный пост",
                publish_date=tomorrow,
                rubric="Тест",
                status="draft",
            )
        )
        self.session.commit()

        home_response = self.call(
            {
                "jsonrpc": "2.0", "id": 9, "method": "tools/call",
                "params": {"name": "get_home_feed", "arguments": {"limit": 5}},
            }
        )
        notifications_response = self.call(
            {
                "jsonrpc": "2.0", "id": 10, "method": "tools/call",
                "params": {"name": "get_notifications", "arguments": {}},
            }
        )
        ideas_response = self.call(
            {
                "jsonrpc": "2.0", "id": 11, "method": "tools/call",
                "params": {"name": "get_post_ideas", "arguments": {}},
            }
        )
        home = json.loads(home_response.body)["result"]["structuredContent"]
        notifications = json.loads(notifications_response.body)["result"]["structuredContent"]
        ideas = json.loads(ideas_response.body)["result"]["structuredContent"]

        self.assertEqual(home["news"][0]["body"], "Обновление главной")
        self.assertEqual(notifications["items"][0]["message"], "Проверить дедлайн заявки")
        self.assertTrue(any(item["title"] == "Запланированный пост" for item in ideas["items"]))

    def test_oauth_discovery_and_access_token(self) -> None:
        resource_metadata = json.loads(content_mcp_protected_resource_metadata().body)
        authorization_metadata = json.loads(content_mcp_authorization_server_metadata().body)

        self.assertEqual(resource_metadata["resource"], f"{APP_BASE_URL}/mcp")
        self.assertEqual(authorization_metadata["code_challenge_methods_supported"], ["S256"])
        self.assertTrue(authorization_metadata["authorization_response_iss_parameter_supported"])
        self.assertIn("registration_endpoint", authorization_metadata)
        route_paths = {route.path for route in app.routes}
        self.assertIn("/.well-known/oauth-protected-resource/mcp", route_paths)
        self.assertIn("/.well-known/oauth-authorization-server/mcp", route_paths)

        access_token = content_mcp_sign_payload(
            {
                "user_id": self.user.id,
                "scope": CONTENT_MCP_SCOPE,
                "resource": f"{APP_BASE_URL}/mcp",
            },
            "access",
        )
        response = self.call({"jsonrpc": "2.0", "id": 4, "method": "ping"}, token=access_token)
        self.assertEqual(response.status_code, 200)


if __name__ == "__main__":
    unittest.main()
