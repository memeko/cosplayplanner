from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse
import re
import secrets

import requests


STATUS_LABELS = {
    "pending": "Проверка",
    "waiting": "Нужен отклик",
    "materials": "Ждём материалы",
    "review": "Рассмотрено",
    "approved": "Принята",
    "disapproved": "Отклонена",
}


@dataclass(frozen=True)
class Cosplay2Application:
    request_id: str
    status: str
    number: str = ""
    title: str = ""
    event_title: str = ""
    event_url: str = ""
    event_sort_time: int = 0


def status_label(value: str | None) -> str:
    normalized = str(value or "").strip().lower()
    return STATUS_LABELS.get(normalized, normalized or "Неизвестен")


def _event_url(event: dict[str, Any]) -> str:
    for key in ("hostname", "host", "url"):
        value = str(event.get(key) or "").strip()
        if not value:
            continue
        if value.startswith("//"):
            value = f"https:{value}"
        if value.startswith(("http://", "https://")):
            parsed = urlparse(value)
            hostname = str(parsed.hostname or "").lower()
            if hostname.endswith(".ru") and hostname != "cosplay2.ru" and not hostname.endswith(".cosplay2.ru"):
                hostname = f"{hostname[:-3]}.cosplay2.ru"
                port = f":{parsed.port}" if parsed.port else ""
                value = parsed._replace(netloc=f"{hostname}{port}").geturl()
            return value.rstrip("/")
    return ""


def parse_applications_payload(payload: Any) -> list[Cosplay2Application]:
    if not isinstance(payload, dict):
        return []
    raw_events = payload.get("events")
    raw_data = payload.get("data")
    events = raw_events if isinstance(raw_events, list) else []
    data = raw_data if isinstance(raw_data, (list, dict)) else []
    event_by_id: dict[str, dict[str, Any]] = {}
    for event in events:
        if not isinstance(event, dict):
            continue
        for key in ("id", "event_id", "e_id"):
            value = str(event.get(key) or "").strip()
            if value:
                event_by_id[value] = event

    rows: list[tuple[dict[str, Any], dict[str, Any]]] = []
    if isinstance(data, list):
        for item in data:
            if isinstance(item, dict):
                rows.append((item, {}))
    else:
        for event_key, items in data.items():
            event = event_by_id.get(str(event_key), {})
            if isinstance(items, list):
                rows.extend((item, event) for item in items if isinstance(item, dict))
            elif isinstance(items, dict):
                rows.append((items, event))

    result: list[Cosplay2Application] = []
    seen: set[str] = set()
    for row, parent_event in rows:
        request_id = str(row.get("r_id") or row.get("request_id") or "").strip()
        status = str(row.get("status") or "").strip().lower()
        if not request_id or not status or request_id in seen:
            continue
        seen.add(request_id)
        # In the current Cosplay2 payload, `id` on a data row is the event id;
        # the application itself is identified by `r_id`.
        event_id = str(row.get("event_id") or row.get("e_id") or row.get("id") or "").strip()
        event = event_by_id.get(event_id) or parent_event
        base_url = _event_url(event)
        result.append(
            Cosplay2Application(
                request_id=request_id,
                status=status,
                number=str(row.get("number") or row.get("request_number") or "").strip(),
                title=str(row.get("t_title") or row.get("title") or row.get("nomination") or "").strip(),
                event_title=str(event.get("title") or row.get("event_title") or "").strip(),
                event_url=f"{base_url}/requests/{request_id}" if base_url else "",
                event_sort_time=int(event.get("start_time") or event.get("dt_start_time") or 0),
            )
        )
    return result


class Cosplay2Client:
    def __init__(self, base_url: str = "https://cosplay2.ru", timeout: int = 20) -> None:
        parsed = urlparse(base_url)
        if parsed.scheme != "https" or parsed.hostname not in {"cosplay2.ru", "www.cosplay2.ru"}:
            raise ValueError("Cosplay2 base URL must use https://cosplay2.ru")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.gateway_url = str(os.getenv("COSPLAY2_GATEWAY_URL", "") or "").strip().rstrip("/")
        self.gateway_token = str(os.getenv("COSPLAY2_GATEWAY_TOKEN", "") or "").strip()
        if bool(self.gateway_url) != bool(self.gateway_token):
            raise ValueError("COSPLAY2_GATEWAY_URL and COSPLAY2_GATEWAY_TOKEN must be configured together")
        if self.gateway_url:
            parsed_gateway = urlparse(self.gateway_url)
            if parsed_gateway.scheme != "https" or not parsed_gateway.hostname:
                raise ValueError("COSPLAY2_GATEWAY_URL must be an HTTPS URL")
        self._gateway_user_id = 0
        self._gateway_profile_name = ""
        self._gateway_applications: list[Cosplay2Application] | None = None
        self.session = requests.Session()
        # Cosplay2 is protected by a WAF that rejects obvious bot user agents
        # from some hosting networks. These requests reproduce the headers of
        # the site's own Angular client; no browser cookies are copied.
        self.session.headers.update(
            {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0.0.0 Safari/537.36"
                ),
                "Accept": "application/json, text/plain, */*",
                "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.7",
                "Origin": self.base_url,
                "Referer": f"{self.base_url}/",
                "X-Requested-With": "XMLHttpRequest",
            }
        )
        proxy_url = str(os.getenv("COSPLAY2_PROXY_URL", "") or "").strip()
        if proxy_url:
            parsed_proxy = urlparse(proxy_url)
            if parsed_proxy.scheme not in {"http", "https"} or not parsed_proxy.hostname:
                raise ValueError("COSPLAY2_PROXY_URL must be an HTTP(S) proxy URL")
            self.session.proxies.update({"http": proxy_url, "https": proxy_url})

    def _gateway_post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        if not self.gateway_url:
            raise RuntimeError("Cosplay2 gateway is not configured")
        response = self.session.post(
            f"{self.gateway_url}{path}",
            json=payload,
            headers={"Authorization": f"Bearer {self.gateway_token}"},
            timeout=max(self.timeout, 50),
        )
        try:
            result = response.json()
        except requests.JSONDecodeError:
            result = {}
        if not response.ok:
            error = str(result.get("error") or f"HTTP {response.status_code}").strip()
            raise RuntimeError(f"Cosplay2 gateway: {error}")
        if not isinstance(result, dict) or not result.get("ok"):
            raise RuntimeError(f"Cosplay2 gateway: {str(result.get('error') or 'request failed')}")
        return result

    def get_festival_catalog_html(self) -> str:
        if self.gateway_url:
            result = self._gateway_post("/v1/festival-catalog", {})
            html = str(result.get("html") or "")
            if not html:
                raise RuntimeError("Cosplay2 gateway returned an empty festival catalog")
            return html
        response = self.session.get(
            f"{self.base_url}/",
            headers={"Accept": "text/html,application/xhtml+xml"},
            timeout=self.timeout,
        )
        response.raise_for_status()
        return response.text

    def get_event_request_state(self, event_url: str) -> dict[str, Any]:
        normalized = str(event_url or "").strip().rstrip("/")
        parsed = urlparse(normalized)
        hostname = (parsed.hostname or "").lower()
        if parsed.scheme != "https" or not (hostname == "cosplay2.ru" or hostname.endswith(".cosplay2.ru")):
            raise ValueError("Invalid Cosplay2 event URL")
        if self.gateway_url:
            result = self._gateway_post("/v1/event-request-state", {"event_url": normalized})
            payload = result.get("payload")
            if not isinstance(payload, dict):
                raise RuntimeError("Cosplay2 gateway returned invalid nomination data")
            return payload
        response = self.session.get(
            f"{normalized}/api/events/get_newrequest_state",
            timeout=self.timeout,
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise RuntimeError("Cosplay2 returned invalid nomination data")
        return payload

    def authenticate(self, username: str, password: str) -> int:
        if self.gateway_url:
            result = self._gateway_post("/v1/private-applications", {"username": username, "password": password})
            user = result.get("user") if isinstance(result.get("user"), dict) else {}
            user_id = int(user.get("id") or 0)
            if not user_id:
                raise RuntimeError("Cosplay2 rejected credentials")
            self._gateway_user_id = user_id
            self._gateway_profile_name = str(user.get("title") or "").strip()
            self._gateway_applications = parse_applications_payload(result.get("payload"))
            return user_id
        check = self.session.post(
            f"{self.base_url}/api/users/logincheck",
            json={"name": username, "password": password},
            timeout=self.timeout,
        )
        check.raise_for_status()
        payload = check.json()
        user = payload.get("user") if isinstance(payload, dict) else None
        user_id = int(user.get("id") or 0) if isinstance(user, dict) else 0
        if not user_id or (isinstance(payload, dict) and payload.get("message") not in (None, "", "ok")):
            raise RuntimeError("Cosplay2 rejected credentials")
        login = self.session.post(
            f"{self.base_url}/api/users/login",
            data={"name": username, "password": password, "rememberme": "1", "returnto": self.base_url},
            timeout=self.timeout,
        )
        login.raise_for_status()
        return user_id

    def get_applications(self, user_id: int) -> list[Cosplay2Application]:
        if self.gateway_url:
            if int(user_id) != self._gateway_user_id or self._gateway_applications is None:
                raise RuntimeError("Authenticate through the Cosplay2 gateway first")
            return list(self._gateway_applications)
        response = self.session.post(
            f"{self.base_url}/api/users/get_events",
            # Do not use the `actual` filter: rejected and past applications
            # can disappear from that subset before their final status is seen.
            json={"userId": user_id, "wid": secrets.token_hex(8)},
            timeout=self.timeout,
        )
        response.raise_for_status()
        return parse_applications_payload(response.json())

    def get_public_applications(self, profile_reference: str) -> list[Cosplay2Application]:
        user_id, _profile_url = parse_public_profile_reference(profile_reference)
        if self.gateway_url:
            result = self._gateway_post("/v1/public-applications", {"user_id": user_id})
            return [item for item in parse_applications_payload(result.get("payload")) if item.status == "approved"]
        # Seed the anonymous cookie on the main host. Opening /users/{id}
        # triggers Cosplay2's cross-subdomain autologin redirect chain, which
        # can loop for server-side clients even though the profile is valid.
        seed = self.session.get(f"{self.base_url}/", timeout=self.timeout)
        seed.raise_for_status()
        response = self.session.post(
            f"{self.base_url}/api/users/get_events",
            json={"userId": user_id, "wid": secrets.token_hex(8)},
            timeout=self.timeout,
        )
        response.raise_for_status()
        return [item for item in parse_applications_payload(response.json()) if item.status == "approved"]

    def get_user_profile_name(self, user_id: int) -> str:
        if self.gateway_url:
            if int(user_id) == self._gateway_user_id and self._gateway_profile_name:
                return self._gateway_profile_name
            result = self._gateway_post("/v1/public-profile", {"user_id": int(user_id)})
            return str(result.get("title") or "").strip()
        response = self.session.get(
            f"{self.base_url}/api/users/get",
            params={"user_id": int(user_id)},
            timeout=self.timeout,
        )
        response.raise_for_status()
        payload = response.json()
        user = payload.get("user") if isinstance(payload, dict) else None
        return str(user.get("title") or "").strip() if isinstance(user, dict) else ""

    def get_public_profile_name_from_page(self, profile_reference: str) -> str:
        user_id, profile_url = parse_public_profile_reference(profile_reference)
        if self.gateway_url:
            result = self._gateway_post("/v1/public-profile", {"user_id": user_id})
            return str(result.get("title") or "").strip()
        # Establish the anonymous cookie on the main page first, avoiding the
        # cross-subdomain autologin redirect used for a cold profile request.
        seed = self.session.get(f"{self.base_url}/", timeout=self.timeout)
        seed.raise_for_status()
        response = self.session.get(profile_url, timeout=self.timeout)
        response.raise_for_status()

        blocks = re.findall(
            r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
            response.text,
            flags=re.IGNORECASE | re.DOTALL,
        )

        def find_person_name(value: Any) -> str:
            if isinstance(value, dict):
                item_type = str(value.get("@type") or "").lower()
                item_url = str(value.get("url") or value.get("@id") or "")
                if item_type == "person" and item_url.rstrip("/").endswith(f"/users/{user_id}"):
                    return str(value.get("name") or "").strip()
                for nested in value.values():
                    found = find_person_name(nested)
                    if found:
                        return found
            elif isinstance(value, list):
                for nested in value:
                    found = find_person_name(nested)
                    if found:
                        return found
            return ""

        for block in blocks:
            try:
                profile_name = find_person_name(json.loads(block.strip()))
            except (json.JSONDecodeError, TypeError):
                continue
            if profile_name:
                return profile_name
        return ""


def parse_public_profile_reference(value: str | None) -> tuple[int, str]:
    raw = str(value or "").strip()
    if re.fullmatch(r"\d{1,12}", raw):
        user_id = int(raw)
        if user_id <= 0:
            raise ValueError("Invalid Cosplay2 profile code")
        return user_id, f"https://cosplay2.ru/users/{user_id}"

    parsed = urlparse(raw)
    hostname = (parsed.hostname or "").lower()
    match = re.fullmatch(r"/users/(\d{1,12})/?", parsed.path or "")
    if parsed.scheme != "https" or not match or not (
        hostname == "cosplay2.ru" or hostname.endswith(".cosplay2.ru")
    ):
        raise ValueError("Use a Cosplay2 user code or an https://*.cosplay2.ru/users/… link")
    user_id = int(match.group(1))
    # User profiles are global, so keep one stable canonical link even when an
    # event subdomain was pasted.
    return user_id, f"https://cosplay2.ru/users/{user_id}"
