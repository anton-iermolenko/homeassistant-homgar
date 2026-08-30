"""Regression test: subscribeStatus resubscribes under the identity it just got.

``subscribe_status`` recovers from a rejected token (1001/1004) by calling
``_reauth()`` and retrying once. The request body carries a ``userInfo`` block
naming the app session being subscribed, built from ``_mqtt_credentials`` — and
``login()`` replaces ``_mqtt_credentials`` wholesale from the login response.

Building the body once and reusing it for the retry therefore resubscribed under
the deviceName/productKey that had just been invalidated. The cloud answers that
happily, so nothing raises; the credentials handed back are simply for a session
the MQTT feed is not on, and real-time updates go quiet until the next renewal
tries again with the same stale body.

Runs on the host (aiohttp and homeassistant.exceptions are stubbed) and in the
ha-test container.
"""
from __future__ import annotations

import asyncio
import importlib.util
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path


def _find_repo_root() -> Path:
    for start in (Path(__file__).resolve().parent, Path.cwd(), Path("/config")):
        current = start
        while True:
            if (current / "custom_components" / "homgar" / "api" / "client.py").exists():
                return current
            if current.parent == current:
                break
            current = current.parent
    raise RuntimeError("Could not locate repository root containing custom_components/homgar")


ROOT = _find_repo_root()


def _load_module(module_name: str, relative_path: str):
    path = ROOT / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


# --- Minimal aiohttp stub (aiohttp is not a test-env dependency) -------------


class _ClientTimeout:
    def __init__(self, total=None, connect=None, sock_connect=None, sock_read=None):
        self.total = total
        self.connect = connect
        self.sock_connect = sock_connect
        self.sock_read = sock_read


class _ClientSession:  # only needed for the type annotation in __init__
    pass


if "aiohttp" not in sys.modules:
    _aiohttp_stub = types.ModuleType("aiohttp")
    _aiohttp_stub.ClientTimeout = _ClientTimeout
    _aiohttp_stub.ClientSession = _ClientSession
    _aiohttp_stub.ClientError = type("ClientError", (Exception,), {})
    sys.modules["aiohttp"] = _aiohttp_stub

# See run_token_reauth_tests.py: the real homeassistant.exceptions pulls in
# aiohttp's ClientResponse, so stub just the class client.py needs.
if "homeassistant.exceptions" not in sys.modules:
    _ha_pkg = sys.modules.setdefault("homeassistant", types.ModuleType("homeassistant"))
    _ha_exc_stub = types.ModuleType("homeassistant.exceptions")
    _ha_exc_stub.HomeAssistantError = type("HomeAssistantError", (Exception,), {})
    _ha_pkg.exceptions = _ha_exc_stub
    sys.modules["homeassistant.exceptions"] = _ha_exc_stub

sys.modules.setdefault("custom_components", types.ModuleType("custom_components"))
sys.modules.setdefault("custom_components.homgar", types.ModuleType("custom_components.homgar"))
sys.modules.setdefault("custom_components.homgar.api", types.ModuleType("custom_components.homgar.api"))
_load_module("custom_components.homgar.const", "custom_components/homgar/const.py")
client_mod = _load_module("custom_components.homgar.api.client", "custom_components/homgar/api/client.py")


PASS = 0
FAIL = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    global PASS, FAIL
    if condition:
        print(f"  ✅ {name}")
        PASS += 1
    else:
        print(f"  ❌ {name}{': ' + detail if detail else ''}")
        FAIL += 1


class _FakeResp:
    def __init__(self, payload):
        self._payload = payload
        self.status = 200

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self):
        return self._payload

    async def text(self):
        return ""


# The login response rotates the MQTT session identity. This is the whole point
# of the test: whatever the retry sends must come from *this*, not from the
# credentials the client was holding beforehand.
_FRESH_DEVICE_NAME = "fresh-device"
_FRESH_PRODUCT_KEY = "fresh-product"
_LOGIN_PAYLOAD = {
    "code": 0,
    "ts": 1700000000000,
    "mqttHostUrl": "mqtt.example.com:1883",
    "data": {
        "token": "fresh-token",
        "refreshToken": "r",
        "tokenExpired": 3600,
        "mqttHostUrl": "mqtt.example.com:1883",
        "user": {
            "productKey": _FRESH_PRODUCT_KEY,
            "deviceName": _FRESH_DEVICE_NAME,
            "deviceSecret": "fresh-secret",
        },
    },
}

_STALE_DEVICE_NAME = "stale-device"
_STALE_PRODUCT_KEY = "stale-product"

_NOT_TOKEN = {"code": 1001, "msg": "NOT_TOKEN"}
_SUBSCRIBE_OK = {"code": 0, "data": {"deviceName": "sub", "deviceSecret": "s", "productKey": "p"}}


class _RecordingSession:
    """Answers login + subscribeStatus, recording every subscribeStatus body."""

    def __init__(self, subscribe_payloads: list[dict]):
        self._subscribe_payloads = list(subscribe_payloads)
        self.login_posts = 0
        self.subscribe_bodies: list[dict] = []

    def post(self, url, **kwargs):
        if url.endswith("/auth/basic/app/login"):
            self.login_posts += 1
            return _FakeResp(_LOGIN_PAYLOAD)
        if url.endswith("/app/device/subscribeStatus"):
            self.subscribe_bodies.append(kwargs.get("json"))
            if not self._subscribe_payloads:
                raise AssertionError("subscribeStatus called more times than queued")
            return _FakeResp(self._subscribe_payloads.pop(0))
        raise AssertionError(f"Unexpected POST to {url}")

    def get(self, url, **kwargs):
        raise AssertionError(f"Unexpected GET to {url}")


def _make_client(subscribe_payloads):
    session = _RecordingSession(subscribe_payloads)
    client = client_mod.HomGarClient("31", "a@b.com", "pw", session, "homgar")
    # A token whose LOCAL clock is still valid, so ensure_auth does not log in
    # first: the stale token goes out and the server rejects it.
    client._token = "stale-token"
    client._refresh_token = "stale-refresh"
    client._token_expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
    client._mqtt_credentials = {
        "product_key": _STALE_PRODUCT_KEY,
        "device_name": _STALE_DEVICE_NAME,
        "device_secret": "stale-secret",
        "mqtt_host": "old.example.com",
        "mqtt_port": 1883,
    }
    return client, session


_HUBS = [{"deviceName": "hub", "mid": 1, "productKey": "hub-pk", "hid": 7}]


async def _test_retry_uses_refreshed_identity():
    client, session = _make_client([_NOT_TOKEN, _SUBSCRIBE_OK])
    await client.subscribe_status(hid=7, hubs=_HUBS)

    check(
        "subscribeStatus was sent twice (original + retry)",
        len(session.subscribe_bodies) == 2,
        f"bodies={len(session.subscribe_bodies)}",
    )
    check("exactly one re-login happened", session.login_posts == 1, f"login_posts={session.login_posts}")
    if len(session.subscribe_bodies) != 2:
        return

    first, retry = session.subscribe_bodies
    check(
        "the first attempt uses the pre-reauth identity",
        first["userInfo"]["deviceName"] == _STALE_DEVICE_NAME,
        f"got {first['userInfo']['deviceName']!r}",
    )
    check(
        "the retry sends the deviceName issued by the re-login",
        retry["userInfo"]["deviceName"] == _FRESH_DEVICE_NAME,
        f"got {retry['userInfo']['deviceName']!r}",
    )
    check(
        "the retry sends the productKey issued by the re-login",
        retry["userInfo"]["productKey"] == _FRESH_PRODUCT_KEY,
        f"got {retry['userInfo']['productKey']!r}",
    )
    check(
        "the retry does not resend the invalidated identity",
        retry["userInfo"]["deviceName"] != _STALE_DEVICE_NAME
        and retry["userInfo"]["productKey"] != _STALE_PRODUCT_KEY,
        f"got {retry['userInfo']!r}",
    )
    check(
        "the retry carries a fresh pushId",
        retry["userInfo"]["pushId"] != first["userInfo"]["pushId"],
        f"got {retry['userInfo']['pushId']!r}",
    )
    for field in ("hid", "hidList", "subscribe", "unsubscribe"):
        check(
            f"the retry preserves the subscription target ({field})",
            retry[field] == first[field],
            f"{first[field]!r} -> {retry[field]!r}",
        )


async def _test_clean_response_sends_one_body():
    client, session = _make_client([_SUBSCRIBE_OK])
    await client.subscribe_status(hid=7, hubs=_HUBS)
    check(
        "a clean response sends exactly one subscribeStatus body",
        len(session.subscribe_bodies) == 1,
        f"bodies={len(session.subscribe_bodies)}",
    )
    check(
        "a clean response does not re-login",
        session.login_posts == 0,
        f"login_posts={session.login_posts}",
    )
    check(
        "a clean response uses the current identity",
        session.subscribe_bodies[0]["userInfo"]["deviceName"] == _STALE_DEVICE_NAME,
        f"got {session.subscribe_bodies[0]['userInfo']['deviceName']!r}",
    )


def main() -> int:
    print("\n🧪 subscribeStatus payload freshness regression tests")
    asyncio.run(_test_retry_uses_refreshed_identity())
    asyncio.run(_test_clean_response_sends_one_body())
    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
