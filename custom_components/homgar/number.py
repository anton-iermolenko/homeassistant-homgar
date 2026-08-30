from __future__ import annotations

import logging
from typing import Any

from homeassistant.components.number import NumberEntity, NumberMode
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import UnitOfTime
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import (
    DOMAIN,
    CONF_GROUP_MULTI_ZONE_DEVICES,
    CONF_VALVE_DURATION_UNIT,
    DEFAULT_VALVE_DURATION_UNIT,
    VALVE_DURATION_UNIT_MINUTES,
    VALVE_DURATION_UNIT_SECONDS,
    controller_device_identifier,
    format_port_device_name,
    format_port_entity_name,
    zone_device_identifier,
)
from .coordinator import HomGarCoordinator
from .decoder import get_valve_ports

_LOGGER = logging.getLogger(__name__)

# Devices such as the Diivoo WT-09W accept run times up to 12 hours natively in
# the HomGar app, so the number entity mirrors that ceiling (see issue #62).
DURATION_MIN_SECONDS = 1
DURATION_MAX_SECONDS = 43200  # 12 hours
DURATION_STEP_SECONDS = 1
DURATION_DEFAULT_SECONDS = 600
DURATION_MIN_MINUTES = 1
DURATION_MAX_MINUTES = 720  # 12 hours
DURATION_STEP_MINUTES = 1

# Durations are mirrored into HA storage, not just RestoreEntity state. Restore
# state is only readable by the entity that owns it and only once it has been
# added to hass, so valve.py could not consult it when a run started before the
# number entity had a state (fresh restart, or the entity was disabled/removed).
# Those runs silently fell back to DEFAULT_DURATION_SECONDS.
DURATION_STORE_VERSION = 1
_DURATION_STORE_OBJECT_KEY = "_duration_store"
_DURATION_STORE_DATA_KEY = "_duration_store_data"
_DURATION_STORE_PAYLOAD_KEY = "durations"


def _duration_unit_from_options(coordinator: HomGarCoordinator) -> str:
    """Return the configured duration number unit."""
    unit = coordinator._entry.options.get(CONF_VALVE_DURATION_UNIT, DEFAULT_VALVE_DURATION_UNIT)
    if unit == VALVE_DURATION_UNIT_SECONDS:
        return VALVE_DURATION_UNIT_SECONDS
    return VALVE_DURATION_UNIT_MINUTES


def _duration_seconds_from_native(value: float, unit: str) -> int:
    """Convert a duration number's native value to seconds."""
    if unit == VALVE_DURATION_UNIT_SECONDS:
        return int(value)
    return int(value * 60)


def _duration_native_from_seconds(seconds: int, unit: str) -> float:
    """Convert seconds to the duration number's configured native unit."""
    if unit == VALVE_DURATION_UNIT_SECONDS:
        return float(seconds)
    return seconds / 60


def _duration_bounds_seconds(unit: str) -> tuple[int, int]:
    """Return valid duration bounds in seconds for the configured unit."""
    if unit == VALVE_DURATION_UNIT_SECONDS:
        return DURATION_MIN_SECONDS, DURATION_MAX_SECONDS
    return DURATION_MIN_MINUTES * 60, DURATION_MAX_MINUTES * 60


def _clamp_duration_seconds(seconds: int, unit: str) -> int:
    """Clamp a duration to the range representable by the configured unit."""
    minimum, maximum = _duration_bounds_seconds(unit)
    return min(max(seconds, minimum), maximum)


def _duration_storage_key(mid: int | str, addr: int | str, zone_num: int) -> str:
    """Return the stable per-zone key used inside the duration store.

    Deliberately not the entity unique_id: the store outlives entity registry
    churn (rename, re-add, grouping option flips) and is keyed only by the
    device coordinates valve.py already has in hand.
    """
    return f"{mid}_{addr}_zone{zone_num}"


def _duration_store_name(entry_id: str) -> str:
    """Return the storage file name for one config entry's zone durations."""
    return f"{DOMAIN}_{entry_id}_zone_durations"


def _get_duration_store(hass: HomeAssistant, entry_id: str):
    """Return the cached duration Store for this entry, creating it on first use."""
    entry_data = hass.data.setdefault(DOMAIN, {}).setdefault(entry_id, {})
    store = entry_data.get(_DURATION_STORE_OBJECT_KEY)
    if store is None:
        from homeassistant.helpers.storage import Store

        store = Store(hass, DURATION_STORE_VERSION, _duration_store_name(entry_id))
        entry_data[_DURATION_STORE_OBJECT_KEY] = store
    return store


def _sanitize_durations(raw: object) -> dict[str, int]:
    """Coerce a loaded store payload into validated ``key -> seconds`` pairs.

    A hand-edited or partially written store file must not be able to hand
    valve.py a duration outside the range the cloud accepts.
    """
    if not isinstance(raw, dict):
        return {}
    durations: dict[str, int] = {}
    for key, value in raw.items():
        try:
            seconds = int(value)
        except (TypeError, ValueError):
            continue
        if DURATION_MIN_SECONDS <= seconds <= DURATION_MAX_SECONDS:
            durations[str(key)] = seconds
    return durations


async def _async_load_durations(hass: HomeAssistant, entry_id: str) -> dict[str, int]:
    """Load this entry's saved durations, cached on hass.data after first read.

    The cache is the live dict handed to callers, so a save mutates it in place
    and every zone entity plus valve.py sees the update without another read.
    It is dropped with the rest of the entry data on unload.
    """
    entry_data = hass.data.setdefault(DOMAIN, {}).setdefault(entry_id, {})
    cached = entry_data.get(_DURATION_STORE_DATA_KEY)
    if cached is not None:
        return cached

    loaded = await _get_duration_store(hass, entry_id).async_load() or {}
    durations = _sanitize_durations(loaded.get(_DURATION_STORE_PAYLOAD_KEY))
    entry_data[_DURATION_STORE_DATA_KEY] = durations
    return durations


async def _async_save_duration_seconds(
    hass: HomeAssistant, entry_id: str, key: str, seconds: int
) -> None:
    """Persist one zone duration, skipping the write when nothing changed."""
    durations = await _async_load_durations(hass, entry_id)
    if durations.get(key) == int(seconds):
        return
    durations[key] = int(seconds)
    await _get_duration_store(hass, entry_id).async_save(
        {_DURATION_STORE_PAYLOAD_KEY: durations}
    )


async def async_get_saved_duration_seconds(
    hass: HomeAssistant,
    entry_id: str,
    mid: int | str,
    addr: int | str,
    zone_num: int,
) -> int | None:
    """Return the persisted run duration for a zone, or None if never set.

    Read by valve.py when the companion number entity has no usable state.
    """
    durations = await _async_load_durations(hass, entry_id)
    return durations.get(_duration_storage_key(mid, addr, zone_num))


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    data = hass.data[DOMAIN][entry.entry_id]
    coordinator: HomGarCoordinator = data["coordinator"]

    sensors_cfg = coordinator.data.get("sensors", {})
    entities: list[HomGarZoneDurationNumber] = []

    for key, info in sensors_cfg.items():
        model = info.get("model")
        valve_ports = get_valve_ports(model) if model else []
        if not valve_ports:
            continue

        for port in valve_ports:
            entities.append(
                HomGarZoneDurationNumber(coordinator, key, info, port)
            )
            _LOGGER.debug(
                "Creating duration number entity: key=%s port=%s",
                key, port,
            )

    if entities:
        async_add_entities(entities)


class HomGarZoneDurationNumber(CoordinatorEntity, NumberEntity, RestoreEntity):
    """Configurable run duration for a single irrigation zone.

    The value is mirrored into HA storage on every change and restored from
    there on startup, falling back to RestoreEntity for installs that predate
    the store.  When a valve is opened without an explicit duration override in
    the service call data, valve.py reads this entity's current value — or, if
    the entity has no usable state yet, the stored value.
    """

    _attr_mode = NumberMode.BOX
    _attr_icon = "mdi:timer-outline"

    def __init__(
        self,
        coordinator: HomGarCoordinator,
        sensor_key: str,
        sensor_info: dict,
        zone_num: int,
    ) -> None:
        super().__init__(coordinator)
        self._sensor_key = sensor_key
        self._sensor_info = sensor_info
        self._zone_num = zone_num
        self._duration_unit = _duration_unit_from_options(coordinator)
        self._current_seconds = _clamp_duration_seconds(
            DURATION_DEFAULT_SECONDS,
            self._duration_unit,
        )

        if self._duration_unit == VALVE_DURATION_UNIT_SECONDS:
            self._attr_native_min_value = DURATION_MIN_SECONDS
            self._attr_native_max_value = DURATION_MAX_SECONDS
            self._attr_native_step = DURATION_STEP_SECONDS
            self._attr_native_unit_of_measurement = UnitOfTime.SECONDS
        else:
            self._attr_native_min_value = DURATION_MIN_MINUTES
            self._attr_native_max_value = DURATION_MAX_MINUTES
            self._attr_native_step = DURATION_STEP_MINUTES
            self._attr_native_unit_of_measurement = UnitOfTime.MINUTES

        hid = sensor_info["hid"]
        mid = sensor_info["mid"]
        addr = sensor_info["addr"]
        sub_name = sensor_info.get("sub_name") or f"Valve Hub {addr}"

        self._attr_unique_id = f"rainpoint_{mid}_{addr}_zone{zone_num}_duration"
        self._storage_key = _duration_storage_key(mid, addr, zone_num)
        self._attr_name = format_port_entity_name(
            sub_name,
            sensor_info,
            zone_num,
            "Duration",
            use_device_prefix=(
                self.coordinator._entry.options.get(CONF_GROUP_MULTI_ZONE_DEVICES, False)
                and len(get_valve_ports(sensor_info.get("model"))) > 1
            ),
        )

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        entry_id = self.coordinator._entry.entry_id

        saved_seconds = await async_get_saved_duration_seconds(
            self.hass,
            entry_id,
            self._sensor_info["mid"],
            self._sensor_info["addr"],
            self._zone_num,
        )
        if saved_seconds is not None:
            self._current_seconds = _clamp_duration_seconds(
                saved_seconds,
                self._duration_unit,
            )
            _LOGGER.debug(
                "Loaded stored duration for %s: %ss",
                self._attr_unique_id, self._current_seconds,
            )
            return

        last_state = await self.async_get_last_state()
        if last_state is not None:
            try:
                restored = float(last_state.state)
                restored_unit = last_state.attributes.get("unit_of_measurement")
                if restored_unit == UnitOfTime.SECONDS:
                    restored_seconds = int(restored)
                else:
                    # Legacy duration entities were always stored as minutes.
                    restored_seconds = int(restored * 60)
                self._current_seconds = _clamp_duration_seconds(
                    restored_seconds,
                    self._duration_unit,
                )
                if DURATION_MIN_SECONDS <= restored_seconds <= DURATION_MAX_SECONDS:
                    _LOGGER.debug(
                        "Restored duration for %s: %ss",
                        self._attr_unique_id, self._current_seconds,
                    )
                # Seed the store from restore state so the first valve run after
                # upgrading already has a duration to read, without waiting for
                # the user to touch the number entity.
                await _async_save_duration_seconds(
                    self.hass, entry_id, self._storage_key, self._current_seconds,
                )
            except (ValueError, TypeError):
                pass

    @property
    def native_value(self) -> float:
        return _duration_native_from_seconds(self._current_seconds, self._duration_unit)

    async def async_set_native_value(self, value: float) -> None:
        seconds = _duration_seconds_from_native(float(value), self._duration_unit)
        self._current_seconds = _clamp_duration_seconds(seconds, self._duration_unit)
        await _async_save_duration_seconds(
            self.hass,
            self.coordinator._entry.entry_id,
            self._storage_key,
            self._current_seconds,
        )
        self.async_write_ha_state()

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        attrs: dict[str, Any] = {
            "duration_unit": self._duration_unit,
            "duration_seconds": self._current_seconds,
        }
        
        # Add firmware version from sensor info
        sensors = self.coordinator.data.get("sensors", {})
        info = sensors.get(self._sensor_key) or {}
        firmware_version = info.get("firmware_version")
        if firmware_version:
            attrs["firmware_version"] = firmware_version
        
        # Add device timestamp from decoded data
        data = self.coordinator.data.get("sensors", {}).get(self._sensor_key, {}).get("data", {})
        if "device_timestamp" in data:
            attrs["device_timestamp"] = data["device_timestamp"]
            attrs["timestamp_method"] = data.get("timestamp_method")
            attrs["timestamp_source"] = data.get("timestamp_source", "server")
        elif "server_timestamp" in data:
            attrs["device_timestamp"] = data["server_timestamp"]
            attrs["timestamp_source"] = data.get("timestamp_source", "server")
        
        return attrs

    @property
    def device_info(self) -> dict[str, Any]:
        mid = self._sensor_info["mid"]
        addr = self._sensor_info["addr"]
        sub_name = self._sensor_info.get("sub_name") or f"Valve Hub {addr}"
        model = self._sensor_info.get("model") or "Unknown"
        parent_ident = controller_device_identifier(self._sensor_info)
        if (
            self.coordinator._entry.options.get(CONF_GROUP_MULTI_ZONE_DEVICES, False)
            and len(get_valve_ports(model)) > 1
        ):
            return {
                "identifiers": {(DOMAIN, zone_device_identifier(mid, addr, self._zone_num))},
                "name": format_port_device_name(sub_name, self._sensor_info, self._zone_num),
                "manufacturer": "RainPoint",
                "model": model,
                "via_device": (DOMAIN, parent_ident),
            }
        if self._sensor_info.get("type_flag") == 1:
            return {
                "identifiers": {(DOMAIN, f"rainpoint_hub_{mid}")},
                "name": sub_name,
                "manufacturer": "RainPoint",
                "model": model,
            }
        return {
            "identifiers": {(DOMAIN, f"{mid}_{addr}")},
            "name": sub_name,
            "manufacturer": "RainPoint",
            "model": model,
        }
