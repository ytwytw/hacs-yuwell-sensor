from __future__ import annotations

from functools import partial
import logging
from datetime import datetime, timedelta
from typing import Any

import voluptuous as vol

from homeassistant.const import CONF_ADDRESS, CONF_ENTITY_ID, CONF_NAME
from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import device_registry as dr
from homeassistant.util import dt as dt_util

from .const import (
    CONF_ACTIVATION_MODE,
    CONF_AUTH_K,
    CONF_AUTH_R,
    CONF_DEVICE_COMMUNICATE_ID,
    CONF_EXPIRY_DATE,
    CONF_LOT,
    CONF_PROBE_VERIFIED,
    CONF_RETIRED,
    CONF_PRODUCTION_DATE,
    CONF_RAW_UDI,
    CONF_SENSOR_CODE,
    DOMAIN,
    MANUFACTURER,
    MODEL,
    PLATFORMS,
    SERVICE_DEBUG_BACKFILL_PROBE,
    SERVICE_REPAIR_RECORDER_HISTORY,
    SERVICE_RESET_ARCHIVE_COUNTERS,
    SERVICE_RETRY_ACTIVATION,
    SERVICE_SET_SENSOR_RETIRED,
    SERVICE_SET_ACTIVATION_CONTEXT,
)
from .coordinator import YuwellCoordinator
from .history import HistoricalStatePoint, async_import_state_history
from .manager import async_get_manager
from .models import YuwellConfigEntry, YuwellDeviceState, YuwellRuntimeData
from .runtime import YuwellRuntime

_LOGGER = logging.getLogger(__name__)

_SERVICE_SCHEMA = vol.Schema(
    {
        vol.Optional(CONF_ENTITY_ID, default="sensor.yuwell_history_probe"): cv.entity_id,
        vol.Optional(CONF_NAME, default="Yuwell History Probe"): cv.string,
        vol.Optional("count", default=10): vol.All(vol.Coerce(int), vol.Range(min=1, max=500)),
        vol.Optional("minutes_step", default=3): vol.All(vol.Coerce(int), vol.Range(min=1, max=60)),
        vol.Optional("end_minutes_ago", default=30): vol.All(
            vol.Coerce(int), vol.Range(min=1, max=60 * 24 * 30)
        ),
        vol.Optional("starting_value", default=100): vol.All(
            vol.Coerce(int), vol.Range(min=1, max=500)
        ),
        vol.Optional("unit", default="mg/dL"): cv.string,
        vol.Optional("sensor_label", default="debug_probe"): cv.string,
    }
)

_SET_ACTIVATION_CONTEXT_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_ADDRESS): cv.string,
        vol.Optional(CONF_SENSOR_CODE): cv.string,
        vol.Optional(CONF_RAW_UDI): cv.string,
        vol.Optional(CONF_LOT): cv.string,
        vol.Optional(CONF_PRODUCTION_DATE): cv.string,
        vol.Optional(CONF_EXPIRY_DATE): cv.string,
        vol.Optional(CONF_DEVICE_COMMUNICATE_ID): cv.string,
        vol.Optional(CONF_AUTH_K): vol.Coerce(float),
        vol.Optional(CONF_AUTH_R): vol.Coerce(float),
    }
)
_ACTIVATION_TARGET_SCHEMA = vol.Schema({vol.Required(CONF_ADDRESS): cv.string})
_SET_RETIRED_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_ADDRESS): cv.string,
        vol.Required(CONF_RETIRED): cv.boolean,
    }
)
_REPAIR_RECORDER_HISTORY_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_ADDRESS): cv.string,
    }
)


def _domain_data(hass: HomeAssistant) -> dict[str, Any]:
    data = hass.data.setdefault(DOMAIN, {})
    data.setdefault("runtimes_by_entry_id", {})
    data.setdefault("owner_entry_id_by_address", {})
    data.setdefault("runtime_entry_ids_by_address", {})
    data.setdefault("services_registered", False)
    return data


def _normalize_address(address: str) -> str:
    return address.strip().upper()


def _entry_created_at(entry: YuwellConfigEntry) -> Any:
    created_at = getattr(entry, "created_at", None)
    if created_at is None:
        return None
    if isinstance(created_at, str):
        created_at = dt_util.parse_datetime(created_at)
    if created_at is None or not isinstance(created_at, datetime):
        return None
    return dt_util.as_utc(created_at)


def _entries_for_address(hass: HomeAssistant, address: str) -> list[YuwellConfigEntry]:
    normalized_address = _normalize_address(address)
    entries = [
        entry
        for entry in hass.config_entries.async_entries(DOMAIN)
        if _normalize_address(entry.data.get(CONF_ADDRESS, "")) == normalized_address
    ]
    if not entries:
        return []

    created_at_values = [_entry_created_at(entry) for entry in entries]
    # Older HA entries may not expose a reliable created_at; in that case preserve
    # Home Assistant's async_entries ordering instead of inventing a new one.
    if all(value is not None for value in created_at_values):
        entries.sort(key=lambda entry: _entry_created_at(entry))
    return entries


def _refresh_address_owner(
    hass: HomeAssistant,
    address: str,
) -> YuwellConfigEntry | None:
    domain_data = _domain_data(hass)
    normalized_address = _normalize_address(address)
    entries = _entries_for_address(hass, normalized_address)
    if not entries:
        domain_data["owner_entry_id_by_address"].pop(normalized_address, None)
        domain_data["runtime_entry_ids_by_address"].pop(normalized_address, None)
        return None

    domain_data["owner_entry_id_by_address"][normalized_address] = entries[0].entry_id
    runtime_entry_ids = domain_data["runtime_entry_ids_by_address"].setdefault(
        normalized_address, set()
    )
    runtime_entry_ids.intersection_update(entry.entry_id for entry in entries)
    return entries[0]


def _resolve_runtime_by_address(hass: HomeAssistant, address: str) -> YuwellRuntime | None:
    normalized_address = _normalize_address(address)
    owner_entry = _refresh_address_owner(hass, normalized_address)
    if owner_entry is None:
        return None
    return _domain_data(hass)["runtimes_by_entry_id"].get(owner_entry.entry_id)


async def _async_reconcile_duplicate_entry(
    hass: HomeAssistant,
    entry: YuwellConfigEntry,
) -> YuwellConfigEntry:
    owner_entry = _refresh_address_owner(hass, entry.data[CONF_ADDRESS])
    if owner_entry is None:
        return entry
    if owner_entry.entry_id == entry.entry_id or entry.data.get(CONF_RETIRED):
        return owner_entry

    hass.config_entries.async_update_entry(
        entry,
        data={**entry.data, CONF_RETIRED: True},
    )
    _LOGGER.warning(
        "Auto-retired duplicate Yuwell config entry %s for %s; canonical owner is %s",
        entry.entry_id,
        _normalize_address(entry.data[CONF_ADDRESS]),
        owner_entry.entry_id,
    )
    return owner_entry


async def _handle_debug_backfill_probe(hass: HomeAssistant, call: ServiceCall) -> None:
    entity_id: str = call.data[CONF_ENTITY_ID]
    friendly_name: str = call.data[CONF_NAME]
    count: int = call.data["count"]
    minutes_step: int = call.data["minutes_step"]
    end_minutes_ago: int = call.data["end_minutes_ago"]
    starting_value: int = call.data["starting_value"]
    unit: str = call.data["unit"]
    sensor_label: str = call.data["sensor_label"]

    end_time = dt_util.utcnow() - timedelta(minutes=end_minutes_ago)
    points: list[HistoricalStatePoint] = []
    for index in range(count):
        sample_time = end_time - timedelta(minutes=(count - index - 1) * minutes_step)
        sample_value = str(starting_value + index)
        attributes = {
            "friendly_name": friendly_name,
            "unit_of_measurement": unit,
            "state_class": "measurement",
            "history_source": sensor_label,
            "history_index": index,
            "imported_at": dt_util.utcnow().isoformat(),
        }
        points.append(HistoricalStatePoint(sample_time, sample_value, attributes))

    imported = await async_import_state_history(hass, entity_id, points)
    _LOGGER.info(
        "Imported %s historical probe samples for %s ending at %s",
        imported,
        entity_id,
        end_time.isoformat(),
    )


async def _handle_set_activation_context(hass: HomeAssistant, call: ServiceCall) -> None:
    runtime = _resolve_runtime_by_address(hass, call.data[CONF_ADDRESS])
    if runtime is None:
        raise HomeAssistantError(
            f"No Yuwell runtime found for {_normalize_address(call.data[CONF_ADDRESS])}"
        )

    await runtime.async_set_activation_context(
        sensor_code=call.data.get(CONF_SENSOR_CODE),
        raw_udi=call.data.get(CONF_RAW_UDI),
        lot=call.data.get(CONF_LOT),
        production_date=call.data.get(CONF_PRODUCTION_DATE),
        expiry_date=call.data.get(CONF_EXPIRY_DATE),
        k=call.data.get(CONF_AUTH_K),
        r=call.data.get(CONF_AUTH_R),
        device_communicate_id=call.data.get(CONF_DEVICE_COMMUNICATE_ID),
    )


async def _handle_retry_activation(hass: HomeAssistant, call: ServiceCall) -> None:
    runtime = _resolve_runtime_by_address(hass, call.data[CONF_ADDRESS])
    if runtime is None:
        raise HomeAssistantError(
            f"No Yuwell runtime found for {_normalize_address(call.data[CONF_ADDRESS])}"
        )
    await runtime.async_retry_activation()


async def _handle_reset_archive_counters(hass: HomeAssistant, call: ServiceCall) -> None:
    runtime = _resolve_runtime_by_address(hass, call.data[CONF_ADDRESS])
    if runtime is None:
        raise HomeAssistantError(
            f"No Yuwell runtime found for {_normalize_address(call.data[CONF_ADDRESS])}"
        )
    await runtime.async_reset_archive_counters()


async def _handle_set_sensor_retired(hass: HomeAssistant, call: ServiceCall) -> None:
    runtime = _resolve_runtime_by_address(hass, call.data[CONF_ADDRESS])
    if runtime is None:
        raise HomeAssistantError(
            f"No Yuwell runtime found for {_normalize_address(call.data[CONF_ADDRESS])}"
        )
    await runtime.async_set_retired(call.data[CONF_RETIRED])


async def _handle_repair_recorder_history(hass: HomeAssistant, call: ServiceCall) -> None:
    runtime = _resolve_runtime_by_address(hass, call.data[CONF_ADDRESS])
    if runtime is None:
        raise HomeAssistantError(
            f"No Yuwell runtime found for {_normalize_address(call.data[CONF_ADDRESS])}"
        )
    await runtime.async_reconcile_recorder_history(force_full_scan=True)


def _async_register_services(hass: HomeAssistant) -> None:
    domain_data = _domain_data(hass)
    if domain_data["services_registered"]:
        return

    hass.services.async_register(
        DOMAIN,
        SERVICE_DEBUG_BACKFILL_PROBE,
        partial(_handle_debug_backfill_probe, hass),
        schema=_SERVICE_SCHEMA,
    )
    hass.services.async_register(
        DOMAIN,
        SERVICE_SET_ACTIVATION_CONTEXT,
        partial(_handle_set_activation_context, hass),
        schema=_SET_ACTIVATION_CONTEXT_SCHEMA,
    )
    hass.services.async_register(
        DOMAIN,
        SERVICE_RETRY_ACTIVATION,
        partial(_handle_retry_activation, hass),
        schema=_ACTIVATION_TARGET_SCHEMA,
    )
    hass.services.async_register(
        DOMAIN,
        SERVICE_RESET_ARCHIVE_COUNTERS,
        partial(_handle_reset_archive_counters, hass),
        schema=_ACTIVATION_TARGET_SCHEMA,
    )
    hass.services.async_register(
        DOMAIN,
        SERVICE_REPAIR_RECORDER_HISTORY,
        partial(_handle_repair_recorder_history, hass),
        schema=_REPAIR_RECORDER_HISTORY_SCHEMA,
    )
    hass.services.async_register(
        DOMAIN,
        SERVICE_SET_SENSOR_RETIRED,
        partial(_handle_set_sensor_retired, hass),
        schema=_SET_RETIRED_SCHEMA,
    )
    domain_data["services_registered"] = True


async def async_setup(hass: HomeAssistant, config: dict[str, Any]) -> bool:
    """Set up Yuwell Anytime services."""
    manager = await async_get_manager(hass)
    domain_data = _domain_data(hass)
    domain_data["manager"] = manager
    for entry in hass.config_entries.async_entries(DOMAIN):
        _refresh_address_owner(hass, entry.data.get(CONF_ADDRESS, ""))
    _async_register_services(hass)
    return True


async def async_setup_entry(hass: HomeAssistant, entry: YuwellConfigEntry) -> bool:
    """Set up Yuwell Anytime from a config entry."""
    manager = await async_get_manager(hass)
    domain_data = _domain_data(hass)
    domain_data["manager"] = manager
    _async_register_services(hass)
    await _async_reconcile_duplicate_entry(hass, entry)

    address = entry.data[CONF_ADDRESS]
    name = entry.data.get(CONF_NAME, entry.title or address)
    checkpoint = manager.storage.get_checkpoint(address)
    auth_state = manager.storage.get_auth_state(address)
    auth_changed = False
    entry_auth_overrides = {
        "activation_mode": entry.data.get(CONF_ACTIVATION_MODE),
        "sensor_code": entry.data.get(CONF_SENSOR_CODE),
        "raw_udi": entry.data.get(CONF_RAW_UDI),
        "lot": entry.data.get(CONF_LOT),
        "production_date": entry.data.get(CONF_PRODUCTION_DATE),
        "expiry_date": entry.data.get(CONF_EXPIRY_DATE),
        "k": entry.data.get(CONF_AUTH_K),
        "r": entry.data.get(CONF_AUTH_R),
        "device_communicate_id": entry.data.get(CONF_DEVICE_COMMUNICATE_ID),
    }
    for field_name, value in entry_auth_overrides.items():
        if value is None or getattr(auth_state, field_name) == value:
            continue
        setattr(auth_state, field_name, value)
        auth_changed = True
    if auth_changed:
        await manager.storage.async_set_auth_state(address, auth_state)
    latest_sample = manager.storage.get_latest_sample(address)
    probe_verified = bool(entry.data.get(CONF_PROBE_VERIFIED))
    if not probe_verified and (
        latest_sample is not None
        or checkpoint.confirmed_glucose_id is not None
        or checkpoint.live_anchor_id is not None
    ):
        hass.config_entries.async_update_entry(
            entry,
            data={**entry.data, CONF_PROBE_VERIFIED: True},
        )
        probe_verified = True

    state = YuwellDeviceState(
        address=address,
        name=name,
        retired=bool(entry.data.get(CONF_RETIRED)),
        latest_glucose_id=checkpoint.live_anchor_id
        if checkpoint.live_anchor_id is not None
        else None if latest_sample is None else latest_sample.glucose_id,
        latest_glucose_mg=None if latest_sample is None else latest_sample.glucose_mg,
        latest_sample_at=checkpoint.live_anchor_sample_at
        if checkpoint.live_anchor_sample_at is not None
        else None if latest_sample is None else latest_sample.sample_timestamp,
        latest_sample=latest_sample,
        last_seen=checkpoint.last_success_at
        if checkpoint.last_success_at is not None
        else None if latest_sample is None else latest_sample.received_at,
        last_connectable_advertisement_at=checkpoint.last_connectable_advertisement_at,
        cipher=(
            None
            if latest_sample is None and auth_state.cipher is None
            else auth_state.cipher if latest_sample is None else latest_sample.cipher
        ),
        protocol_variant=None if latest_sample is None else latest_sample.variant,
        compatibility="gatt_shape_verified" if probe_verified else "name_match_pending_validation",
        checkpoint=checkpoint,
        auth=auth_state,
    )
    coordinator = YuwellCoordinator(hass, state)
    runtime = YuwellRuntime(hass, entry, coordinator, manager)
    entry.runtime_data = YuwellRuntimeData(
        coordinator=coordinator,
        state=state,
        runtime=runtime,
        manager=manager,
    )

    device_registry = dr.async_get(hass)
    device_registry.async_get_or_create(
        config_entry_id=entry.entry_id,
        connections={(dr.CONNECTION_BLUETOOTH, address)},
        manufacturer=MANUFACTURER,
        model=MODEL,
        name=name,
    )

    normalized_address = _normalize_address(address)
    domain_data["runtimes_by_entry_id"][entry.entry_id] = runtime
    domain_data["runtime_entry_ids_by_address"].setdefault(normalized_address, set()).add(
        entry.entry_id
    )
    _refresh_address_owner(hass, normalized_address)

    if PLATFORMS:
        await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    await runtime.start()
    return True


async def async_unload_entry(hass: HomeAssistant, entry: YuwellConfigEntry) -> bool:
    """Unload a Yuwell Anytime config entry."""
    await entry.runtime_data.runtime.stop()
    domain_data = _domain_data(hass)
    normalized_address = _normalize_address(entry.data[CONF_ADDRESS])
    domain_data["runtimes_by_entry_id"].pop(entry.entry_id, None)
    runtime_entry_ids = domain_data["runtime_entry_ids_by_address"].get(normalized_address)
    if runtime_entry_ids is not None:
        runtime_entry_ids.discard(entry.entry_id)
        if not runtime_entry_ids:
            domain_data["runtime_entry_ids_by_address"].pop(normalized_address, None)
    _refresh_address_owner(hass, normalized_address)
    if not PLATFORMS:
        return True
    return await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
