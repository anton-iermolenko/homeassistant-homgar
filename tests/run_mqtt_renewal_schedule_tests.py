"""Regression tests: only ever one MQTT renewal timer, and it dies with the entry.

MQTT subscription credentials expire roughly every ten minutes, so the
integration keeps a self-rescheduling renewal chain running. Every timer in that
chain used to be armed with a bare ``hass.loop.call_later``, which returns no
handle. Nothing could cancel them, with two consequences:

* A backoff retry that overlapped an already-scheduled renewal left two chains
  running, each arming its own successor. Because each renewal invalidates the
  credentials the previous one obtained, the chains fight: they knock each
  other's MQTT session offline and the count keeps growing.
* Timers outlived the config entry. After an unload or reload they still fired,
  operating on entry data that had been popped.

These tests pin the replacement contract: arming supersedes, unload cancels, and
the scheduled callbacks accept the argument HA actually passes them.

Runs on the host (HA and sibling modules are stubbed) and in the ha-test
container.
"""
from __future__ import annotations

import asyncio
import importlib.util
import sys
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
# only needed for those imports to resolve — none of it is exercised here, which
# is the point: the scheduling contract is independent of the rest.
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


class _Timer:
    def __init__(self, delay, action):
        self.delay = delay
        self.action = action
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


class _FakeHass:
    """Records every armed timer in place of homeassistant.helpers.event."""

    def __init__(self):
        self.data: dict = {}
        self.timers: list[_Timer] = []

    def call_later(self, delay, action):
        timer = _Timer(delay, action)
        self.timers.append(timer)
        return timer.cancel


class _FakeEntry:
    def __init__(self, entry_id="entry-1"):
        self.entry_id = entry_id
        self.title = "Test Account"
        self.data: dict = {}


def _install_fake_scheduler(hass: _FakeHass):
    """Point the module's async_call_later at the fake, returning its unsub."""
    homgar.async_call_later = lambda _hass, delay, action: hass.call_later(delay, action)


def _entry_data(hass, entry):
    return hass.data.setdefault(DOMAIN, {}).setdefault(entry.entry_id, {})


def _test_arming_replaces_the_previous_timer():
    hass, entry = _FakeHass(), _FakeEntry()
    _install_fake_scheduler(hass)
    _entry_data(hass, entry)

    async def _action(_now):
        return None

    homgar._schedule_mqtt_renewal(hass, entry, 100, _action)
    homgar._schedule_mqtt_renewal(hass, entry, 200, _action)

    check("both arm attempts created a timer", len(hass.timers) == 2, f"timers={len(hass.timers)}")
    check("arming again cancels the previous timer", hass.timers[0].cancelled)
    check("the newly armed timer is left running", not hass.timers[1].cancelled)
    check(
        "exactly one timer is live after two arms",
        sum(1 for t in hass.timers if not t.cancelled) == 1,
    )
    check(
        "the live handle is the most recent one",
        hass.timers[1].delay == 200,
        f"delay={hass.timers[1].delay}",
    )


def _test_cancel_is_idempotent():
    hass, entry = _FakeHass(), _FakeEntry()
    _install_fake_scheduler(hass)
    data = _entry_data(hass, entry)

    async def _action(_now):
        return None

    homgar._schedule_mqtt_renewal(hass, entry, 100, _action)
    homgar._cancel_mqtt_renewal(data)
    check("cancelling stops the timer", hass.timers[0].cancelled)
    check(
        "cancelling clears the stored handle",
        homgar._MQTT_RENEWAL_UNSUB_KEY not in data,
        f"data keys={list(data)}",
    )
    homgar._cancel_mqtt_renewal(data)  # must not raise
    homgar._cancel_mqtt_renewal({})  # never-armed entry data
    check("cancelling twice, or when never armed, is a no-op", True)


def _test_unloaded_entry_is_not_rearmed():
    """A renewal already in flight when the entry unloads must not rearm.

    async_unload_entry pops the entry's hass.data slot. Recreating it here would
    leave a timer that nothing owns and unload can no longer cancel — the leak
    this scheduler exists to prevent, reintroduced through the back door.
    """
    hass, entry = _FakeHass(), _FakeEntry()
    _install_fake_scheduler(hass)
    hass.data[DOMAIN] = {}  # entry slot popped by async_unload_entry

    async def _action(_now):
        return None

    homgar._schedule_mqtt_renewal(hass, entry, 100, _action)
    check("no timer is armed for an unloaded entry", hass.timers == [], f"timers={len(hass.timers)}")
    check(
        "the unloaded entry's hass.data slot is not recreated",
        entry.entry_id not in hass.data[DOMAIN],
        f"got {list(hass.data[DOMAIN])!r}",
    )

    # Same via the retry path, which is how an in-flight renewal actually fails.
    homgar._schedule_mqtt_renewal_retry(hass, entry, {}, "boom")
    check("a backoff retry does not rearm an unloaded entry either", hass.timers == [])


def _test_retry_uses_capped_backoff():
    hass, entry = _FakeHass(), _FakeEntry()
    _install_fake_scheduler(hass)
    data = _entry_data(hass, entry)

    expected = list(homgar._MQTT_RENEWAL_BACKOFF_SECONDS)
    # One extra attempt past the end of the table: the delay must hold at the
    # last value rather than walking off the end.
    for attempt in range(len(expected) + 1):
        homgar._schedule_mqtt_renewal_retry(hass, entry, data, "boom")

    delays = [t.delay for t in hass.timers]
    check(
        "retry delays follow the backoff table and hold at its last value",
        delays == expected + [expected[-1]],
        f"got {delays!r}",
    )
    check(
        "each retry leaves only one live timer",
        sum(1 for t in hass.timers if not t.cancelled) == 1,
        f"live={sum(1 for t in hass.timers if not t.cancelled)}",
    )
    check(
        "the retry counter tracks the attempts",
        data["_mqtt_renewal_retry_count"] == len(expected) + 1,
        f"got {data['_mqtt_renewal_retry_count']!r}",
    )


def _test_scheduled_action_fires_a_renewal():
    """async_call_later invokes the action with the fire time; it must accept it.

    The previous scheduler passed a zero-argument lambda, so a signature that
    still assumed that would only fail once a timer actually fired — minutes
    later, in a background task, as a swallowed traceback.
    """
    hass, entry = _FakeHass(), _FakeEntry()
    _install_fake_scheduler(hass)
    homgar._schedule_mqtt_renewal_retry(hass, entry, _entry_data(hass, entry), "boom")

    calls = []

    async def _record(passed_hass, passed_entry):
        calls.append((passed_hass, passed_entry))
        return True

    original = homgar._async_renew_mqtt_subscription
    homgar._async_renew_mqtt_subscription = _record
    try:
        asyncio.run(hass.timers[0].action("2026-08-30T00:00:00"))
        ok, detail = True, ""
    except TypeError as exc:
        ok, detail = False, f"signature mismatch: {exc}"
    finally:
        homgar._async_renew_mqtt_subscription = original

    check("the scheduled retry callback accepts the fire-time argument", ok, detail)
    check(
        "firing the timer triggers exactly one renewal for this entry",
        calls == [(hass, entry)],
        f"calls={len(calls)}",
    )


def main() -> int:
    print("\n🧪 MQTT renewal scheduling regression tests")
    _test_arming_replaces_the_previous_timer()
    _test_cancel_is_idempotent()
    _test_unloaded_entry_is_not_rearmed()
    _test_retry_uses_capped_backoff()
    _test_scheduled_action_fires_a_renewal()
    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
