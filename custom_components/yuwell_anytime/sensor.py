from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorStateClass,
)
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.device_registry import CONNECTION_BLUETOOTH, DeviceInfo
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import dt as dt_util

from .const import DOMAIN, MANUFACTURER, MODEL
from .models import YuwellConfigEntry, YuwellDeviceState

AVAILABILITY_GRACE_PERIOD = timedelta(minutes=15)


@dataclass(frozen=True, kw_only=True)
class YuwellSensorDescription(SensorEntityDescription):
    value_fn: Callable[[YuwellDeviceState], Any] | None = None
    entry_value_fn: Callable[[YuwellConfigEntry], Any] | None = None


def _archive_progress(entry: YuwellConfigEntry):
    state = entry.runtime_data.state
    return entry.runtime_data.manager.storage.archive_progress(state.address)


def _archive_remaining_count(entry: YuwellConfigEntry) -> int | None:
    state = entry.runtime_data.state
    progress = _archive_progress(entry)
    return progress.remaining_count(
        floor_id=state.archive_floor_id,
        target_id=state.archive_target_id,
    )


def _archive_range(entry: YuwellConfigEntry) -> str | None:
    return _archive_progress(entry).range_text


def _archive_prefix_missing_count(entry: YuwellConfigEntry) -> int | None:
    state = entry.runtime_data.state
    progress = _archive_progress(entry)
    floor_id = state.archive_floor_id
    if floor_id is None:
        return None
    if state.archive_floor_proven:
        return 0
    if progress.earliest_glucose_id is not None:
        return max(0, progress.earliest_glucose_id - floor_id)
    if state.archive_target_id is None:
        return None
    return max(0, state.archive_target_id - floor_id + 1)


def _archive_coverage_status(entry: YuwellConfigEntry) -> str:
    state = entry.runtime_data.state
    progress = _archive_progress(entry)
    prefix_missing = _archive_prefix_missing_count(entry) or 0
    remaining = _archive_remaining_count(entry)

    if state.archive_target_id is None:
        return "waiting_for_target"
    if progress.sample_count == 0:
        return "waiting_for_first_samples"
    if remaining == 0 and progress.gap_count == 0:
        return "complete"
    has_prefix_missing = prefix_missing > 0
    has_internal_gaps = progress.gap_count > 0
    if has_prefix_missing and has_internal_gaps:
        return "missing_older_prefix_and_internal_gaps"
    if has_prefix_missing:
        return "missing_older_prefix"
    if has_internal_gaps:
        return "missing_internal_gaps"
    if state.archive_next_id is not None:
        return "verifying_archive_floor"
    return "complete"


def _archive_summary(entry: YuwellConfigEntry) -> str:
    state = entry.runtime_data.state
    progress = _archive_progress(entry)
    prefix_missing = _archive_prefix_missing_count(entry) or 0
    remaining = _archive_remaining_count(entry)

    if state.archive_target_id is None:
        return "Waiting for target glucose id."
    if progress.sample_count == 0:
        return f"No archived samples yet; targeting 1..{state.archive_target_id}."

    parts = [f"Stored {progress.range_text or 'no ids'}"]
    if prefix_missing > 0:
        older_end = (progress.earliest_glucose_id or state.archive_target_id or 1) - 1
        parts.append(f"missing older ids 1..{older_end}")
    elif state.archive_floor_proven and state.archive_floor_id not in {None, 1}:
        parts.append(f"sensor floor proved at id {state.archive_floor_id}")
    if progress.gap_count > 0:
        parts.append(f"{progress.gap_count} gaps inside stored range")
    if remaining not in {None, 0}:
        parts.append(f"{remaining} unresolved ids")
    if state.archive_next_id is not None:
        parts.append(f"next archive id {state.archive_next_id}")
    if remaining == 0 and progress.gap_count == 0:
        parts.append("complete")
    return "; ".join(parts)


def _archive_backfill_status(entry: YuwellConfigEntry) -> str:
    state = entry.runtime_data.state
    progress = _archive_progress(entry)

    if state.import_state == "waiting_for_anchor":
        return "waiting_for_anchor"
    if state.next_missing_glucose_id is not None and state.archive_next_id is not None:
        return "repairing_gaps_and_backfilling_archive"
    if state.next_missing_glucose_id is not None:
        return "repairing_gaps"
    if state.archive_next_id is not None:
        return "backfilling_archive"
    if state.import_state.startswith("retrying:latest_catchup"):
        return "retrying_latest_catchup"
    if state.import_state.startswith("retrying:archive_backfill"):
        return "retrying_archive_backfill"
    if state.import_state.startswith("retrying:"):
        return "retrying"
    if state.import_state.startswith("queued:latest_catchup") or state.import_state.startswith(
        "importing:latest_catchup"
    ):
        return "catching_up_latest"
    if state.import_state.startswith("queued:archive_backfill") or state.import_state.startswith(
        "importing:archive_backfill"
    ):
        return "backfilling_archive"
    if progress.sample_count == 0:
        return "waiting_for_first_samples"
    return "complete"


SENSOR_DESCRIPTIONS: tuple[YuwellSensorDescription, ...] = (
    YuwellSensorDescription(
        key="glucose_id",
        name="Glucose ID",
        icon="mdi:counter",
        value_fn=lambda state: state.latest_glucose_id,
    ),
    YuwellSensorDescription(
        key="confirmed_glucose_id",
        name="Confirmed Glucose ID",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.confirmed_glucose_id,
    ),
    YuwellSensorDescription(
        key="backfill_target_id",
        name="Backfill Target ID",
        icon="mdi:database-arrow-down-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.backfill_target_id,
    ),
    YuwellSensorDescription(
        key="next_missing_glucose_id",
        name="Next Missing Glucose ID",
        icon="mdi:database-search",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.next_missing_glucose_id,
    ),
    YuwellSensorDescription(
        key="archive_target_id",
        name="Archive Target ID",
        icon="mdi:archive-arrow-down",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.archive_target_id,
    ),
    YuwellSensorDescription(
        key="archive_floor_id",
        name="Archive Floor ID",
        icon="mdi:archive-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.archive_floor_id,
    ),
    YuwellSensorDescription(
        key="archive_next_id",
        name="Archive Next ID",
        icon="mdi:archive-refresh",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.archive_next_id,
    ),
    YuwellSensorDescription(
        key="archive_sample_count",
        name="Archive Sample Count",
        icon="mdi:database",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=lambda entry: _archive_progress(entry).sample_count,
    ),
    YuwellSensorDescription(
        key="archive_missing_count",
        name="Archive Missing Count",
        icon="mdi:database-alert-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=lambda entry: _archive_progress(entry).gap_count,
    ),
    YuwellSensorDescription(
        key="archive_prefix_missing_count",
        name="Archive Prefix Missing Count",
        icon="mdi:archive-remove-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=_archive_prefix_missing_count,
    ),
    YuwellSensorDescription(
        key="archive_remaining_count",
        name="Archive Remaining Count",
        icon="mdi:database-clock-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=_archive_remaining_count,
    ),
    YuwellSensorDescription(
        key="archive_range",
        name="Archive Range",
        icon="mdi:arrow-expand-horizontal",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=_archive_range,
    ),
    YuwellSensorDescription(
        key="archive_backfill_status",
        name="Archive Backfill Status",
        icon="mdi:timeline-check-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=_archive_backfill_status,
    ),
    YuwellSensorDescription(
        key="archive_coverage_status",
        name="Archive Coverage Status",
        icon="mdi:archive-check-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=_archive_coverage_status,
    ),
    YuwellSensorDescription(
        key="archive_summary",
        name="Archive Summary",
        icon="mdi:text-box-search-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        entry_value_fn=_archive_summary,
    ),
    YuwellSensorDescription(
        key="runtime_state",
        name="Runtime State",
        icon="mdi:bluetooth-transfer",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.runtime_state,
    ),
    YuwellSensorDescription(
        key="protocol_state",
        name="Protocol State",
        icon="mdi:bluetooth-connect",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.protocol_state,
    ),
    YuwellSensorDescription(
        key="import_state",
        name="Import State",
        icon="mdi:database-sync",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.import_state,
    ),
    YuwellSensorDescription(
        key="glucose_mmol",
        name="Glucose mmol/L",
        native_unit_of_measurement="mmol/L",
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda state: None
        if state.latest_sample is None
        else round(state.latest_sample.glucose_mmol, 1),
    ),
    YuwellSensorDescription(
        key="trend",
        name="Trend",
        icon="mdi:trending-up",
        value_fn=lambda state: None if state.latest_sample is None else state.latest_sample.trend,
    ),
    YuwellSensorDescription(
        key="trend_code",
        name="Trend Code",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.trend_code,
    ),
    YuwellSensorDescription(
        key="temperature_c",
        name="Temperature",
        native_unit_of_measurement="°C",
        device_class=SensorDeviceClass.TEMPERATURE,
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda state: None
        if state.latest_sample is None
        else round(state.latest_sample.temperature_c, 2),
    ),
    YuwellSensorDescription(
        key="ib",
        name="IB",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None if state.latest_sample is None else round(state.latest_sample.ib, 2),
    ),
    YuwellSensorDescription(
        key="iw",
        name="IW",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None if state.latest_sample is None else round(state.latest_sample.iw, 2),
    ),
    YuwellSensorDescription(
        key="status_code",
        name="Status Code",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.status_code,
    ),
    YuwellSensorDescription(
        key="error_code",
        name="Error Code",
        icon="mdi:alert-circle-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.error_code,
    ),
    YuwellSensorDescription(
        key="calibration_status",
        name="Calibration Status",
        icon="mdi:scale-balance",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.calibration_status,
    ),
    YuwellSensorDescription(
        key="warn_code",
        name="Warn Code",
        icon="mdi:alert-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.warn_code,
    ),
    YuwellSensorDescription(
        key="glucose_status",
        name="Glucose Status",
        icon="mdi:heart-pulse",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.glucose_status,
    ),
    YuwellSensorDescription(
        key="bg_count",
        name="BG Count",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.bg_count,
    ),
    YuwellSensorDescription(
        key="bgi_count",
        name="BGI Count",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.bgi_count,
    ),
    YuwellSensorDescription(
        key="time_sample_number",
        name="Time Sample Number",
        icon="mdi:timeline-clock-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.time_sample_number,
    ),
    YuwellSensorDescription(
        key="algorithm",
        name="Algorithm",
        icon="mdi:function-variant",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.algorithm,
    ),
    YuwellSensorDescription(
        key="battery_mv",
        name="Battery",
        native_unit_of_measurement="mV",
        device_class=SensorDeviceClass.VOLTAGE,
        state_class=SensorStateClass.MEASUREMENT,
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.battery_mv,
    ),
    YuwellSensorDescription(
        key="be_voltage_mv",
        name="BE Voltage",
        native_unit_of_measurement="mV",
        device_class=SensorDeviceClass.VOLTAGE,
        state_class=SensorStateClass.MEASUREMENT,
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.be_voltage_mv,
    ),
    YuwellSensorDescription(
        key="we_voltage_mv",
        name="WE Voltage",
        native_unit_of_measurement="mV",
        device_class=SensorDeviceClass.VOLTAGE,
        state_class=SensorStateClass.MEASUREMENT,
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.we_voltage_mv,
    ),
    YuwellSensorDescription(
        key="re_voltage_mv",
        name="RE Voltage",
        native_unit_of_measurement="mV",
        device_class=SensorDeviceClass.VOLTAGE,
        state_class=SensorStateClass.MEASUREMENT,
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.re_voltage_mv,
    ),
    YuwellSensorDescription(
        key="ce_voltage_mv",
        name="CE Voltage",
        native_unit_of_measurement="mV",
        device_class=SensorDeviceClass.VOLTAGE,
        state_class=SensorStateClass.MEASUREMENT,
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: None
        if state.latest_sample is None
        else state.latest_sample.ce_voltage_mv,
    ),
    YuwellSensorDescription(
        key="protocol_variant",
        name="Protocol Variant",
        icon="mdi:family-tree",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.protocol_variant,
    ),
    YuwellSensorDescription(
        key="compatibility",
        name="Compatibility",
        icon="mdi:check-decagram-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.compatibility,
    ),
    YuwellSensorDescription(
        key="activation_mode",
        name="Activation Mode",
        icon="mdi:progress-wrench",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.activation_mode,
    ),
    YuwellSensorDescription(
        key="activation_state",
        name="Activation State",
        icon="mdi:state-machine",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.activation_state,
    ),
    YuwellSensorDescription(
        key="sensor_code",
        name="Sensor Code",
        icon="mdi:barcode",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.sensor_code,
    ),
    YuwellSensorDescription(
        key="device_communicate_id",
        name="Device Communicate ID",
        icon="mdi:identifier",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.device_communicate_id,
    ),
    YuwellSensorDescription(
        key="auth_id",
        name="Auth ID",
        icon="mdi:identifier",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.auth_id,
    ),
    YuwellSensorDescription(
        key="cipher_source",
        name="Cipher Source",
        icon="mdi:key-link",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.cipher_source,
    ),
    YuwellSensorDescription(
        key="firmware_version",
        name="Firmware Version",
        icon="mdi:chip",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.firmware_version,
    ),
    YuwellSensorDescription(
        key="firmware_algorithm_version",
        name="Algorithm Version",
        icon="mdi:function-variant",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.firmware_algorithm_version,
    ),
    YuwellSensorDescription(
        key="protocol_code",
        name="Protocol Code",
        icon="mdi:alpha-p-circle-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.protocol_code,
    ),
    YuwellSensorDescription(
        key="version_supported",
        name="Supported Firmware",
        icon="mdi:check-circle-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.version_supported,
    ),
    YuwellSensorDescription(
        key="query_ssn_hex",
        name="Query SSN Hex",
        icon="mdi:code-braces",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.query_ssn_hex,
    ),
    YuwellSensorDescription(
        key="k",
        name="K",
        icon="mdi:alpha-k-circle-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.k,
    ),
    YuwellSensorDescription(
        key="r",
        name="R",
        icon="mdi:alpha-r-circle-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.r,
    ),
    YuwellSensorDescription(
        key="last_reset_unbind_type",
        name="Last Reset Unbind Type",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.last_reset_unbind_type,
    ),
    YuwellSensorDescription(
        key="last_reset_tips",
        name="Last Reset Tips",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.last_reset_tips,
    ),
    YuwellSensorDescription(
        key="last_check_result",
        name="Last Check Result",
        icon="mdi:counter",
        entity_category=EntityCategory.DIAGNOSTIC,
        value_fn=lambda state: state.auth.last_check_result,
    ),
)


async def async_setup_entry(
    hass,
    entry: YuwellConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up Yuwell Anytime sensors for a config entry."""
    async_add_entities(
        [
            YuwellGlucoseSensor(entry),
            *(YuwellCoordinatorSensor(entry, description) for description in SENSOR_DESCRIPTIONS),
        ]
    )


class YuwellBaseEntity(SensorEntity):
    """Common metadata for Yuwell entities."""

    _attr_has_entity_name = True
    _attr_should_poll = False

    def __init__(self, entry: YuwellConfigEntry) -> None:
        self._state = entry.runtime_data.state
        self._entry = entry

    @property
    def device_info(self) -> DeviceInfo:
        """Describe the parent Yuwell device."""
        return DeviceInfo(
            connections={(CONNECTION_BLUETOOTH, self._state.address)},
            manufacturer=MANUFACTURER,
            model=MODEL,
            name=self._state.name,
        )

    @property
    def available(self) -> bool:
        """Keep sleepy or retired devices visible without deleting their history."""
        if self._state.retired:
            return True
        if self._state.connected:
            return True
        if self._state.last_seen is not None and (
            dt_util.utcnow() - self._state.last_seen <= AVAILABILITY_GRACE_PERIOD
        ):
            return True
        if self._state.last_connectable_advertisement_at is not None and (
            dt_util.utcnow() - self._state.last_connectable_advertisement_at
            <= AVAILABILITY_GRACE_PERIOD
        ):
            return True
        return False


class YuwellGlucoseSensor(YuwellBaseEntity):
    """The main glucose entity whose history is written directly with timestamps."""

    _attr_name = "Glucose"
    _attr_native_unit_of_measurement = "mg/dL"
    _attr_icon = "mdi:water"

    def __init__(self, entry: YuwellConfigEntry) -> None:
        super().__init__(entry)
        self._attr_unique_id = (
            f"{DOMAIN}_{self._state.address.replace(':', '').lower()}_glucose_mg"
        )

    @property
    def native_value(self) -> Any:
        """Return the most recent known glucose value."""
        return self._state.latest_glucose_mg

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Expose the latest decoded sample on the live entity."""
        sample = self._state.latest_sample
        if sample is None:
            return {}
        archive_progress = _archive_progress(self._entry)
        attrs: dict[str, Any] = {
            "glucose_id": sample.glucose_id,
            "glucose_mmol": sample.glucose_mmol,
            "sample_timestamp": sample.sample_timestamp.isoformat(),
            "timestamp_source": sample.timestamp_source,
            "source": sample.source,
            "variant": sample.variant,
            "cipher": sample.cipher,
            "trend": sample.trend,
            "trend_code": sample.trend_code,
            "temperature_c": sample.temperature_c,
            "ib": sample.ib,
            "iw": sample.iw,
            "status_code": sample.status_code,
            "error_code": sample.error_code,
            "calibration_status": sample.calibration_status,
            "warn_code": sample.warn_code,
            "glucose_status": sample.glucose_status,
            "bg_count": sample.bg_count,
            "bgi_count": sample.bgi_count,
            "show_glucose": sample.show_glucose,
            "show_glucose_mg": sample.show_glucose_mg,
            "time_sample_number": sample.time_sample_number,
            "algorithm": sample.algorithm,
            "confirmed_glucose_id": self._state.confirmed_glucose_id,
            "backfill_target_id": self._state.backfill_target_id,
            "next_missing_glucose_id": self._state.next_missing_glucose_id,
            "archive_target_id": self._state.archive_target_id,
            "archive_floor_id": self._state.archive_floor_id,
            "archive_floor_proven": self._state.archive_floor_proven,
            "archive_next_id": self._state.archive_next_id,
            "archive_sample_count": archive_progress.sample_count,
            "archive_missing_count": archive_progress.gap_count,
            "archive_prefix_missing_count": _archive_prefix_missing_count(self._entry),
            "archive_remaining_count": _archive_remaining_count(self._entry),
            "archive_range": archive_progress.range_text,
            "archive_backfill_status": _archive_backfill_status(self._entry),
            "archive_coverage_status": _archive_coverage_status(self._entry),
            "archive_summary": _archive_summary(self._entry),
            "archive_earliest_glucose_id": archive_progress.earliest_glucose_id,
            "archive_latest_glucose_id": archive_progress.latest_glucose_id,
            "runtime_state": self._state.runtime_state,
            "protocol_state": self._state.protocol_state,
            "activation_mode": self._state.auth.activation_mode,
            "activation_state": self._state.auth.activation_state,
            "sensor_code": self._state.auth.sensor_code,
            "device_communicate_id": self._state.auth.device_communicate_id,
            "auth_id": self._state.auth.auth_id,
            "cipher_source": self._state.auth.cipher_source,
            "firmware_version": self._state.auth.firmware_version,
            "firmware_algorithm_version": self._state.auth.firmware_algorithm_version,
            "protocol_code": self._state.auth.protocol_code,
            "version_supported": self._state.auth.version_supported,
            "query_ssn_hex": self._state.auth.query_ssn_hex,
            "k": self._state.auth.k,
            "r": self._state.auth.r,
            "last_reset_is_bound": self._state.auth.last_reset_is_bound,
            "last_reset_unbind_type": self._state.auth.last_reset_unbind_type,
            "last_reset_tips": self._state.auth.last_reset_tips,
            "last_check_result": self._state.auth.last_check_result,
            "last_check_field_a": self._state.auth.last_check_field_a,
            "last_check_field_b": self._state.auth.last_check_field_b,
            "last_check_field_c": self._state.auth.last_check_field_c,
        }
        if self._state.auth.sensor_code is not None and len(self._state.auth.sensor_code) > 2:
            attrs["expected_device_name"] = f"Anytime{self._state.auth.sensor_code[2:]}"
        if sample.be_voltage_mv is not None:
            attrs["be_voltage_mv"] = sample.be_voltage_mv
        if sample.we_voltage_mv is not None:
            attrs["we_voltage_mv"] = sample.we_voltage_mv
        if sample.re_voltage_mv is not None:
            attrs["re_voltage_mv"] = sample.re_voltage_mv
        if sample.ce_voltage_mv is not None:
            attrs["ce_voltage_mv"] = sample.ce_voltage_mv
        if sample.battery_mv is not None:
            attrs["battery_mv"] = sample.battery_mv
        return attrs


class YuwellCoordinatorSensor(CoordinatorEntity, YuwellBaseEntity):
    """Coordinator-backed diagnostic sensor."""

    entity_description: YuwellSensorDescription

    def __init__(
        self,
        entry: YuwellConfigEntry,
        description: YuwellSensorDescription,
    ) -> None:
        CoordinatorEntity.__init__(self, entry.runtime_data.coordinator)
        YuwellBaseEntity.__init__(self, entry)
        self.entity_description = description
        self._attr_unique_id = (
            f"{DOMAIN}_{self._state.address.replace(':', '').lower()}_{description.key}"
        )

    @property
    def native_value(self) -> Any:
        """Return the current in-memory state value for this entity."""
        if self.entity_description.entry_value_fn is not None:
            return self.entity_description.entry_value_fn(self._entry)
        if self.entity_description.value_fn is None:
            return None
        return self.entity_description.value_fn(self._state)
