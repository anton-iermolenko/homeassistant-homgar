#!/usr/bin/env python3
"""Regression tests: zone run durations survive in HA storage, not just restore state.

Before this, a duration lived only in RestoreEntity state. Restore state is
readable exclusively by the entity that owns it, and only after that entity has
been added to hass — so when valve.py opened a zone before the number entity had
a usable state (fresh restart, entity disabled, entity never created) it silently
fell back to DEFAULT_DURATION_SECONDS and watered for the wrong length of time.

These tests pin the store contract that valve.py depends on: what is saved is
what is read back, the payload is validated on load, and the cache is shared
rather than re-read per lookup.

Runs on the host (HA modules are stubbed) and in the ha-test container.
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
import types
from pathlib import Path
from types import SimpleNamespace


def _find_repo_root() -> Path:
    for start in (Path(__file__).resolve().parent, Path.cwd(), Path("/config")):
        current = start
        while True:
            if (current / "custom_components" / "homgar" / "number.py").exists():
                return current
            if current.parent == current:
                break
            current = current.parent
    raise RuntimeError("Could not locate repository root containing custom_components/homgar")


ROOT = _find_repo_root()
sys.path.insert(0, str(ROOT))


def _install_homeassistant_stubs() -> None:
    """Register just enough of homeassistant.* to import number.py on a host.

    number.py only needs these names to exist at import time; none of the
    behaviour under test touches real HA internals. Anything already importable
    (i.e. inside the ha-test container) is left alone via setdefault.
    """
    names = [
        "homeassistant",
        "homeassistant.components",
        "homeassistant.components.number",
        "homeassistant.config_entries",
        "homeassistant.const",
        "homeassistant.core",
        "homeassistant.helpers",
        "homeassistant.helpers.entity_platform",
        "homeassistant.helpers.restore_state",
        "homeassistant.helpers.update_coordinator",
    ]
    modules = {name: sys.modules.setdefault(name, types.ModuleType(name)) for name in names}

    def _stub_class(name: str) -> type:
        return type(name, (), {})

    number_mod = modules["homeassistant.components.number"]
    if not hasattr(number_mod, "NumberEntity"):
        number_mod.NumberEntity = _stub_class("NumberEntity")
        number_mod.NumberMode = SimpleNamespace(BOX="box")
    ce = modules["homeassistant.config_entries"]
    if not hasattr(ce, "ConfigEntry"):
        ce.ConfigEntry = _stub_class("ConfigEntry")
    const_mod = modules["homeassistant.const"]
    if not hasattr(const_mod, "UnitOfTime"):
        const_mod.UnitOfTime = SimpleNamespace(SECONDS="s", MINUTES="min")
    core = modules["homeassistant.core"]
    if not hasattr(core, "HomeAssistant"):
        core.HomeAssistant = _stub_class("HomeAssistant")
    ep = modules["homeassistant.helpers.entity_platform"]
    if not hasattr(ep, "AddEntitiesCallback"):
        ep.AddEntitiesCallback = object
    rs = modules["homeassistant.helpers.restore_state"]
    if not hasattr(rs, "RestoreEntity"):
        rs.RestoreEntity = _stub_class("RestoreEntity")
    uc = modules["homeassistant.helpers.update_coordinator"]
    if not hasattr(uc, "CoordinatorEntity"):
        uc.CoordinatorEntity = _stub_class("CoordinatorEntity")


def _load_module(module_name: str, relative_path: str):
    path = ROOT / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


_install_homeassistant_stubs()
sys.modules.setdefault("custom_components", types.ModuleType("custom_components"))
_homgar_pkg = sys.modules.setdefault(
    "custom_components.homgar", types.ModuleType("custom_components.homgar")
)
_homgar_pkg.__path__ = [str(ROOT / "custom_components" / "homgar")]
_load_module("custom_components.homgar.const", "custom_components/homgar/const.py")
_load_module("custom_components.homgar.decoder", "custom_components/homgar/decoder.py")
# number.py only uses HomGarCoordinator as a type annotation, so a placeholder
# avoids dragging the coordinator's HA dependencies into this suite.
_coordinator_stub = types.ModuleType("custom_components.homgar.coordinator")
_coordinator_stub.HomGarCoordinator = object
sys.modules["custom_components.homgar.coordinator"] = _coordinator_stub
number = _load_module("custom_components.homgar.number", "custom_components/homgar/number.py")

DOMAIN = "homgar"
ENTRY_ID = "entry-1"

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


class _FakeStore:
    """Stands in for homeassistant.helpers.storage.Store, counting disk hits."""

    def __init__(self, initial: dict | None = None):
        self.data = initial
        self.loads = 0
        self.saves = 0

    async def async_load(self):
        self.loads += 1
        return self.data

    async def async_save(self, data):
        self.saves += 1
        self.data = data


def _fake_hass() -> SimpleNamespace:
    return SimpleNamespace(data={})


def _use_store(hass, store: _FakeStore) -> None:
    """Pre-seed the cached Store object so no real Store is ever constructed."""
    hass.data.setdefault(DOMAIN, {}).setdefault(ENTRY_ID, {})[
        number._DURATION_STORE_OBJECT_KEY
    ] = store


async def _test_save_then_read_round_trip():
    hass = _fake_hass()
    store = _FakeStore()
    _use_store(hass, store)

    await number._async_save_duration_seconds(hass, ENTRY_ID, "9_1_zone2", 900)
    got = await number.async_get_saved_duration_seconds(hass, ENTRY_ID, 9, 1, 2)
    check("a saved duration reads back for the same zone", got == 900, f"got {got!r}")
    check("saving writes the store exactly once", store.saves == 1, f"saves={store.saves}")

    other = await number.async_get_saved_duration_seconds(hass, ENTRY_ID, 9, 1, 3)
    check("an unsaved zone reads back as None", other is None, f"got {other!r}")


async def _test_reads_survive_a_restart():
    """A fresh hass (restart) must see what the previous run persisted."""
    store = _FakeStore()
    hass = _fake_hass()
    _use_store(hass, store)
    await number._async_save_duration_seconds(hass, ENTRY_ID, "9_1_zone1", 1800)

    restarted = _fake_hass()
    _use_store(restarted, store)
    got = await number.async_get_saved_duration_seconds(restarted, ENTRY_ID, 9, 1, 1)
    check("duration is readable after a restart", got == 1800, f"got {got!r}")


async def _test_load_is_cached():
    hass = _fake_hass()
    store = _FakeStore({number._DURATION_STORE_PAYLOAD_KEY: {"9_1_zone1": 300}})
    _use_store(hass, store)

    for _ in range(3):
        await number.async_get_saved_duration_seconds(hass, ENTRY_ID, 9, 1, 1)
    check("repeated lookups read the store file once", store.loads == 1, f"loads={store.loads}")


async def _test_unchanged_value_skips_the_write():
    hass = _fake_hass()
    store = _FakeStore()
    _use_store(hass, store)

    await number._async_save_duration_seconds(hass, ENTRY_ID, "9_1_zone1", 600)
    await number._async_save_duration_seconds(hass, ENTRY_ID, "9_1_zone1", 600)
    check("re-saving the same value does not rewrite the store", store.saves == 1, f"saves={store.saves}")

    await number._async_save_duration_seconds(hass, ENTRY_ID, "9_1_zone1", 601)
    check("a changed value does rewrite the store", store.saves == 2, f"saves={store.saves}")


async def _test_entries_do_not_share_durations():
    hass = _fake_hass()
    _use_store(hass, _FakeStore())
    other_store = _FakeStore()
    hass.data[DOMAIN].setdefault("entry-2", {})[number._DURATION_STORE_OBJECT_KEY] = other_store

    await number._async_save_duration_seconds(hass, ENTRY_ID, "9_1_zone1", 120)
    leaked = await number.async_get_saved_duration_seconds(hass, "entry-2", 9, 1, 1)
    check("a second config entry does not see the first's durations", leaked is None, f"got {leaked!r}")
    check(
        "store file names are per config entry",
        number._duration_store_name(ENTRY_ID) != number._duration_store_name("entry-2"),
    )


def _test_sanitize_rejects_bad_payloads():
    check(
        "a non-dict payload sanitizes to empty",
        number._sanitize_durations(["nope"]) == {},
    )
    check(
        "a missing payload sanitizes to empty",
        number._sanitize_durations(None) == {},
    )
    check(
        "non-numeric values are dropped",
        number._sanitize_durations({"a": "abc", "b": None, "c": 600}) == {"c": 600},
        f"got {number._sanitize_durations({'a': 'abc', 'b': None, 'c': 600})!r}",
    )
    check(
        "out-of-range values are dropped rather than clamped",
        number._sanitize_durations({"lo": 0, "hi": number.DURATION_MAX_SECONDS + 1}) == {},
        f"got {number._sanitize_durations({'lo': 0, 'hi': number.DURATION_MAX_SECONDS + 1})!r}",
    )
    check(
        "the range bounds themselves are kept",
        number._sanitize_durations(
            {"lo": number.DURATION_MIN_SECONDS, "hi": number.DURATION_MAX_SECONDS}
        ) == {"lo": number.DURATION_MIN_SECONDS, "hi": number.DURATION_MAX_SECONDS},
    )


def _test_storage_key_is_stable_and_distinct():
    check(
        "the storage key is derived from device coordinates",
        number._duration_storage_key(9, 1, 2) == "9_1_zone2",
        f"got {number._duration_storage_key(9, 1, 2)!r}",
    )
    check(
        "int and str device coordinates produce the same key",
        number._duration_storage_key("9", "1", 2) == number._duration_storage_key(9, 1, 2),
    )
    keys = {
        number._duration_storage_key(9, 1, 1),
        number._duration_storage_key(9, 1, 2),
        number._duration_storage_key(9, 2, 1),
        number._duration_storage_key(8, 1, 1),
    }
    check("different zones/hubs/devices never collide", len(keys) == 4, f"got {keys!r}")


def main() -> int:
    print("\n🧪 Zone duration persistence regression tests")
    _test_storage_key_is_stable_and_distinct()
    _test_sanitize_rejects_bad_payloads()
    asyncio.run(_test_save_then_read_round_trip())
    asyncio.run(_test_reads_survive_a_restart())
    asyncio.run(_test_load_is_cached())
    asyncio.run(_test_unchanged_value_skips_the_write())
    asyncio.run(_test_entries_do_not_share_durations())

    total = PASS + FAIL
    print(f"\n{'=' * 50}")
    print(f"Duration persistence results: {PASS}/{total} passed, {FAIL} failed")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
