"""Regression tests: an MQTT renewal is a handover, never an overlap.

HomGar issues one observer identity per app session — ``subscribeStatus``
derives ``deviceName`` from ``userInfo`` — and the broker permits a single
connection per identity, evicting the incumbent when a second one arrives.

A renewal that connected its replacement before retiring the outgoing client
therefore started a war rather than a handover: the evicted client's reconnect
loop dialled straight back in, evicting the replacement, which reconnected and
evicted it again. In a real account this produced a burst of ``rc=7`` drops
every renewal cycle (~295s) that never settled.

These tests pin the ordering, and the invariant underneath it: no two clients
are ever live at the same time.

The topology fixture pins the other half of the premise. A WG03 gateway with
two RF hose controllers is one *hub* with two ``subDevices``, so the whole
config entry resolves to a single ``subscribeStatus`` call and a single client
— which is why an overlap costs every device at once rather than degrading one.

Runs on the host (HA and sibling modules are stubbed) and in the ha-test
container.
"""
from __future__ import annotations

import asyncio
import importlib.util
import sys
import time
import types
from pathlib import Path


def _find_repo_root() -> Path:
    for start in (Path(__file__).resolve().parent, Path.cwd(), Path("/config")):
        current = start
        while True:
            if (current / "custom_components" / "homgar" / "__init__.py").exists():
                return current
            if current.parent == current:
                break
            current = current.parent
    raise RuntimeError("Could not locate repository root containing custom_components/homgar")


ROOT = _find_repo_root()


def _stub(name: str, **attrs) -> types.ModuleType:
    """Register a module stub, filling in only names that are not already there."""
    module = sys.modules.setdefault(name, types.ModuleType(name))
    for attr, value in attrs.items():
        if not hasattr(module, attr):
            setattr(module, attr, value)
    return module


def _stub_class(name: str) -> type:
    return type(name, (), {})


# __init__.py pulls in the whole integration at import time. Everything below is
# only needed for those imports to resolve — the handover contract is
# independent of the rest.
_stub("aiohttp", ClientError=type("ClientError", (Exception,), {}))
_stub("voluptuous")
_stub("homeassistant")
_stub("homeassistant.exceptions", ConfigEntryNotReady=_stub_class("ConfigEntryNotReady"))
_stub("homeassistant.config_entries", ConfigEntry=_stub_class("ConfigEntry"))
_stub("homeassistant.core", HomeAssistant=_stub_class("HomeAssistant"))
_stub("homeassistant.helpers")
_stub("homeassistant.helpers.event", async_call_later=lambda *a, **k: (lambda: None))
_stub("homeassistant.helpers.aiohttp_client", async_get_clientsession=lambda *a, **k: None)
_stub("homeassistant.helpers.device_registry")
_stub("homeassistant.helpers.update_coordinator", DataUpdateCoordinator=_stub_class("DataUpdateCoordinator"))
sys.modules["homeassistant"].config_entries = sys.modules["homeassistant.config_entries"]

sys.modules.setdefault("custom_components", types.ModuleType("custom_components"))
_stub("custom_components.homgar.areas", seed_device_areas=lambda *a, **k: None, _fallback_hub_name=lambda *a, **k: "")
_stub("custom_components.homgar.coordinator", HomGarCoordinator=_stub_class("HomGarCoordinator"))
_stub(
    "custom_components.homgar.decoder",
    _MODELS={},
    get_switch_ports=lambda *a, **k: [],
    get_valve_ports=lambda *a, **k: [],
)
_stub("custom_components.homgar.api", HomGarClient=_stub_class("HomGarClient"))
_stub("custom_components.homgar.mqtt_client", HomGarMQTTClient=_stub_class("HomGarMQTTClient"), PAHO_AVAILABLE=False)


def _load_module(module_name: str, relative_path: str):
    path = ROOT / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


_load_module("custom_components.homgar.const", "custom_components/homgar/const.py")
homgar = _load_module("custom_components.homgar", "custom_components/homgar/__init__.py")

DOMAIN = "homgar"
CONF_HIDS = "hids"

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


# ── The account from issue triage: one WG03 gateway, two RF hose controllers ──
#
# HWG0538WRF (WG03) is isMainDevice with supportedSubDevice [272, 277, 312, 269,
# 270, 271]; HTV0535FRF (WT-07W, modelCode 269) and HTV0542FRF (WT-13W,
# modelCode 272) are both isMainDevice:false / subDeviceType:1. So the coordinator
# yields ONE hub carrying TWO subDevices — not three hubs.
WG03_HUB = {
    "mid": 1234567,
    "hid": 42,
    "model": "HWG0538WRF",
    "name": "WG03",
    "deviceName": "wg03-device",
    "productKey": "wg03-product-key",
    "subDevices": [
        {"addr": 1, "model": "HTV0535FRF", "name": "Backyard Hose"},
        {"addr": 2, "model": "HTV0542FRF", "name": "WT-13W"},
    ],
}


class _RecordingMQTTClient:
    """Stands in for HomGarMQTTClient, recording who is on the wire and when."""

    events: list[tuple[str, str]] = []
    instances: list["_RecordingMQTTClient"] = []
    overlaps: list[tuple[str, list[str]]] = []
    connect_result = True

    def __init__(
        self,
        product_key,
        device_name,
        device_secret,
        mqtt_host,
        on_message_callback,
        mqtt_port=1883,
        entry_title="",
    ):
        self.device_secret = device_secret
        self.device_name = device_name
        self.connected = False
        _RecordingMQTTClient.instances.append(self)

    @classmethod
    def reset(cls, connect_result: bool = True) -> None:
        cls.events = []
        cls.instances = []
        cls.overlaps = []
        cls.connect_result = connect_result

    def connect(self) -> bool:
        # The invariant the broker enforces for us in production: dialling in
        # while another client is live is exactly what starts the eviction war.
        live = [i.device_secret for i in _RecordingMQTTClient.instances if i.connected]
        if live:
            _RecordingMQTTClient.overlaps.append((self.device_secret, live))
        _RecordingMQTTClient.events.append(("connect", self.device_secret))
        self.connected = _RecordingMQTTClient.connect_result
        return self.connected

    def disconnect(self) -> None:
        _RecordingMQTTClient.events.append(("disconnect", self.device_secret))
        self.connected = False

    def reconfigure(self, product_key, device_name, device_secret, mqtt_host, mqtt_port=1883):
        # Mirrors the real method: retire the live session, adopt the renewed
        # identity, then dial. Never both at once.
        self.disconnect()
        self.device_secret = device_secret
        self.device_name = device_name
        return self.connect()


class _FakeApiClient:
    def __init__(self):
        self.subscribe_calls: list[tuple] = []

    async def subscribe_status(self, hid, hubs, hid_list):
        self.subscribe_calls.append((hid, [h.get("mid") for h in hubs], list(hid_list)))
        return {
            "deviceName": "observer-device",
            "deviceSecret": "new",
            "productKey": "observer-product-key",
            "mqttHostUrl": "broker.example.com:1883",
            # subscribeStatus credentials live ~355s; the renewal is armed for
            # expire-60s, which is the ~295s cycle seen in real logs.
            "expire": int((time.time() + 355) * 1000),
        }


class _FakeCoordinator:
    def __init__(self, hubs):
        self.data = {"hubs": hubs}


class _Timer:
    def __init__(self, delay, action):
        self.delay = delay
        self.action = action
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


class _FakeHass:
    def __init__(self):
        self.data: dict = {}
        self.timers: list[_Timer] = []

    def call_later(self, delay, action):
        timer = _Timer(delay, action)
        self.timers.append(timer)
        return timer.cancel

    async def async_add_executor_job(self, func, *args):
        return func(*args)


class _FakeEntry:
    def __init__(self, entry_id="entry-1"):
        self.entry_id = entry_id
        self.title = "HomGar/RainPoint (test@example.com)"
        self.data: dict = {CONF_HIDS: [42]}


def _build(connect_result: bool = True, with_old_client: bool = True):
    _RecordingMQTTClient.reset(connect_result)
    homgar.HomGarMQTTClient = _RecordingMQTTClient
    hass, entry = _FakeHass(), _FakeEntry()
    homgar.async_call_later = lambda _hass, delay, action: hass.call_later(delay, action)

    api = _FakeApiClient()
    entry_data = {"client": api, "coordinator": _FakeCoordinator([dict(WG03_HUB)])}
    if with_old_client:
        old = _RecordingMQTTClient(
            product_key="observer-product-key",
            device_name="observer-device",
            device_secret="old",
            mqtt_host="broker.example.com",
            on_message_callback=lambda data: None,
        )
        old.connect()
        _RecordingMQTTClient.events.clear()
        _RecordingMQTTClient.overlaps.clear()
        entry_data["mqtt_client"] = old
    hass.data[DOMAIN] = {entry.entry_id: entry_data}
    return hass, entry, entry_data, api


def _test_old_client_is_retired_before_the_replacement_connects():
    hass, entry, entry_data, _api = _build()

    result = asyncio.run(homgar._async_renew_mqtt_subscription(hass, entry))

    check("the renewal reports success", result is True)
    check(
        "the outgoing client is disconnected before the replacement connects",
        _RecordingMQTTClient.events == [("disconnect", "old"), ("connect", "new")],
        f"events={_RecordingMQTTClient.events!r}",
    )
    check(
        "no two clients are ever live at once",
        _RecordingMQTTClient.overlaps == [],
        f"overlaps={_RecordingMQTTClient.overlaps!r}",
    )
    check(
        "the entry ends up holding the renewed credentials",
        entry_data["mqtt_client"].device_secret == "new",
        f"got {entry_data['mqtt_client'].device_secret!r}",
    )
    check(
        "the renewal reuses the existing client rather than building another",
        len(_RecordingMQTTClient.instances) == 1,
        f"instances={len(_RecordingMQTTClient.instances)}",
    )
    check(
        "the retry counter is cleared on success",
        entry_data.get("_mqtt_renewal_retry_count") == 0,
        f"got {entry_data.get('_mqtt_renewal_retry_count')!r}",
    )


def _test_next_renewal_is_armed_before_expiry():
    hass, entry, _entry_data, _api = _build()

    asyncio.run(homgar._async_renew_mqtt_subscription(hass, entry))

    live = [t for t in hass.timers if not t.cancelled]
    check("exactly one follow-up renewal is armed", len(live) == 1, f"live={len(live)}")
    check(
        "it fires a minute before the credentials expire, not after",
        live and 280 <= live[0].delay <= 300,
        f"delay={live[0].delay if live else None}",
    )


def _test_failed_replacement_is_not_left_half_open():
    """A replacement that cannot connect must not keep its own reconnect loop.

    Leaving it running is what let a failed renewal keep dialling the broker in
    parallel with whatever the entry actually holds.
    """
    hass, entry, entry_data, _api = _build(connect_result=False)

    result = asyncio.run(homgar._async_renew_mqtt_subscription(hass, entry))

    check("the renewal reports failure", result is False)
    check(
        "the failed replacement is closed rather than abandoned",
        _RecordingMQTTClient.events == [
            ("disconnect", "old"),
            ("connect", "new"),
            ("disconnect", "new"),
        ],
        f"events={_RecordingMQTTClient.events!r}",
    )
    check(
        "nothing is left connected after a failed renewal",
        [i.device_secret for i in _RecordingMQTTClient.instances if i.connected] == [],
    )
    check(
        "a backoff retry is armed so the session is not abandoned",
        [t for t in hass.timers if not t.cancelled]
        and hass.timers[-1].delay == homgar._MQTT_RENEWAL_BACKOFF_SECONDS[0],
        f"delays={[t.delay for t in hass.timers]!r}",
    )


def _test_renewal_without_a_previous_client_still_connects():
    """Setup can fall back to polling, leaving no client for the first renewal."""
    hass, entry, entry_data, _api = _build(with_old_client=False)

    result = asyncio.run(homgar._async_renew_mqtt_subscription(hass, entry))

    check("the renewal succeeds with no incumbent to retire", result is True)
    check(
        "only the replacement is connected",
        _RecordingMQTTClient.events == [("connect", "new")],
        f"events={_RecordingMQTTClient.events!r}",
    )


def _test_wg03_topology_yields_one_subscription_and_one_client():
    """One gateway + two RF controllers is one hub, one subscribe, one client.

    This is the premise the whole handover argument rests on. If a future change
    ever fanned out per sub-device, each would race for the same single observer
    slot and reintroduce the eviction war by a different route.
    """
    hass, entry, entry_data, api = _build()

    hubs = entry_data["coordinator"].data["hubs"]
    check("the WG03 account resolves to a single hub", len(hubs) == 1, f"hubs={len(hubs)}")
    check(
        "both hose controllers hang off it as subDevices",
        [sd["model"] for sd in hubs[0]["subDevices"]] == ["HTV0535FRF", "HTV0542FRF"],
        f"got {[sd['model'] for sd in hubs[0]['subDevices']]!r}",
    )

    asyncio.run(homgar._async_renew_mqtt_subscription(hass, entry))

    check(
        "the renewal makes exactly one subscribeStatus call",
        len(api.subscribe_calls) == 1,
        f"calls={api.subscribe_calls!r}",
    )
    check(
        "it subscribes for the gateway, covering both sub-devices",
        api.subscribe_calls[0][1] == [WG03_HUB["mid"]],
        f"got {api.subscribe_calls[0][1]!r}",
    )
    check(
        "it selects the home id, not a per-device id",
        api.subscribe_calls[0][0] == 42,
        f"got {api.subscribe_calls[0][0]!r}",
    )
    check(
        "the whole entry is served by a single client, before and after renewal",
        len(_RecordingMQTTClient.instances) == 1,
        f"instances={len(_RecordingMQTTClient.instances)}",
    )


def main() -> int:
    print("\n🧪 MQTT session handover regression tests")
    _test_old_client_is_retired_before_the_replacement_connects()
    _test_next_renewal_is_armed_before_expiry()
    _test_failed_replacement_is_not_left_half_open()
    _test_renewal_without_a_previous_client_still_connects()
    _test_wg03_topology_yields_one_subscription_and_one_client()
    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
