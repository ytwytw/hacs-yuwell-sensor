from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from homeassistant.core import HomeAssistant
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .const import DOMAIN
from .models import StoredSample, YuwellAuthLifecycleState, YuwellCheckpoint

CHECKPOINT_STORE_VERSION = 1
SAMPLE_ARCHIVE_STORE_VERSION = 1
CHECKPOINT_STORE_KEY = f"{DOMAIN}_checkpoints"
SAMPLE_ARCHIVE_STORE_KEY = f"{DOMAIN}_sample_archive"
RAW_FRAME_LIMIT = 128

_MANAGER_DATA_KEY = "manager"


def _serialize_datetime(value: datetime | None) -> str | None:
    if value is None:
        return None
    return dt_util.as_utc(value).isoformat()


def _deserialize_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None
    return dt_util.parse_datetime(value)


def _serialize_octets(value: tuple[int, ...] | None) -> list[int] | None:
    if value is None:
        return None
    return list(value)


def _deserialize_octets(value: list[int] | tuple[int, ...] | None) -> tuple[int, ...] | None:
    if value is None:
        return None
    return tuple(int(item) for item in value)


def _deserialize_sample(data: dict[str, Any]) -> StoredSample:
    return StoredSample(
        glucose_id=data["glucose_id"],
        sample_timestamp=_deserialize_datetime(data["sample_timestamp"]) or dt_util.utcnow(),
        timestamp_source=data["timestamp_source"],
        received_at=_deserialize_datetime(data["received_at"]) or dt_util.utcnow(),
        source=data["source"],
        variant=data["variant"],
        cipher=data["cipher"],
        glucose_mg=data["glucose_mg"],
        glucose_mmol=data["glucose_mmol"],
        trend=data["trend"],
        trend_code=data["trend_code"],
        temperature_c=data["temperature_c"],
        ib=data["ib"],
        iw=data["iw"],
        status_code=data["status_code"],
        error_code=data["error_code"],
        calibration_status=data["calibration_status"],
        be_voltage_mv=data.get("be_voltage_mv"),
        we_voltage_mv=data.get("we_voltage_mv"),
        re_voltage_mv=data.get("re_voltage_mv"),
        ce_voltage_mv=data.get("ce_voltage_mv"),
        battery_mv=data.get("battery_mv"),
        warn_code=data.get("warn_code"),
        glucose_status=data.get("glucose_status"),
        bg_count=data.get("bg_count"),
        bgi_count=data.get("bgi_count"),
        show_glucose=data.get("show_glucose"),
        show_glucose_mg=data.get("show_glucose_mg"),
        time_sample_number=data.get("time_sample_number"),
        algorithm=data.get("algorithm"),
        raw_frame_hex=data.get("raw_frame_hex"),
    )


@dataclass(slots=True, frozen=True)
class ArchiveProgress:
    sample_count: int = 0
    earliest_glucose_id: int | None = None
    latest_glucose_id: int | None = None
    gap_count: int = 0

    @property
    def range_text(self) -> str | None:
        if self.earliest_glucose_id is None or self.latest_glucose_id is None:
            return None
        return f"{self.earliest_glucose_id}..{self.latest_glucose_id}"

    def remaining_count(self, *, floor_id: int | None, target_id: int | None) -> int | None:
        if target_id is None:
            return None
        if floor_id is None:
            floor_id = self.earliest_glucose_id
        if floor_id is None:
            return None
        if target_id < floor_id:
            return 0
        return max(0, (target_id - floor_id + 1) - self.sample_count)


class YuwellStorage:
    """Persist checkpoints and a bounded decoded sample archive."""

    def __init__(self, hass: HomeAssistant) -> None:
        self._hass = hass
        self._lock = asyncio.Lock()
        self._loaded = False
        self._checkpoint_store = Store[dict[str, Any]](
            hass,
            CHECKPOINT_STORE_VERSION,
            CHECKPOINT_STORE_KEY,
        )
        self._sample_store = Store[dict[str, Any]](
            hass,
            SAMPLE_ARCHIVE_STORE_VERSION,
            SAMPLE_ARCHIVE_STORE_KEY,
        )
        self._checkpoint_data: dict[str, Any] = {"devices": {}}
        self._sample_data: dict[str, Any] = {"devices": {}}

    async def async_load(self) -> None:
        if self._loaded:
            return

        async with self._lock:
            if self._loaded:
                return
            self._checkpoint_data = await self._checkpoint_store.async_load() or {"devices": {}}
            self._sample_data = await self._sample_store.async_load() or {"devices": {}}
            self._checkpoint_data.setdefault("devices", {})
            self._sample_data.setdefault("devices", {})
            self._loaded = True

    def _checkpoint_device_data(self, address: str) -> dict[str, Any]:
        devices = self._checkpoint_data.setdefault("devices", {})
        device = devices.setdefault(address.upper(), {})
        device.setdefault("auth", {})
        return device

    def _sample_device_data(self, address: str) -> dict[str, Any]:
        devices = self._sample_data.setdefault("devices", {})
        device = devices.setdefault(address.upper(), {})
        device.setdefault("samples", {})
        device.setdefault("raw_frames", [])
        return device

    def get_checkpoint(self, address: str) -> YuwellCheckpoint:
        data = self._checkpoint_data.get("devices", {}).get(address.upper(), {})
        return YuwellCheckpoint(
            live_anchor_id=data.get("live_anchor_id"),
            live_anchor_sample_at=_deserialize_datetime(data.get("live_anchor_sample_at")),
            confirmed_glucose_id=data.get("confirmed_glucose_id"),
            backfill_target_id=data.get("backfill_target_id"),
            next_missing_glucose_id=data.get("next_missing_glucose_id"),
            archive_target_id=data.get("archive_target_id"),
            archive_floor_id=data.get("archive_floor_id"),
            archive_floor_proven=data.get("archive_floor_proven", False),
            archive_next_id=data.get("archive_next_id"),
            history_synced_through_id=data.get("history_synced_through_id"),
            last_import_label=data.get("last_import_label"),
            last_success_at=_deserialize_datetime(data.get("last_success_at")),
            last_connectable_advertisement_at=_deserialize_datetime(
                data.get("last_connectable_advertisement_at")
            ),
        )

    def get_auth_state(self, address: str) -> YuwellAuthLifecycleState:
        data = self._checkpoint_data.get("devices", {}).get(address.upper(), {}).get("auth", {})
        return YuwellAuthLifecycleState(
            device_communicate_id=data.get("device_communicate_id"),
            auth_id=data.get("auth_id"),
            random_a=_deserialize_octets(data.get("random_a")),
            random_b=_deserialize_octets(data.get("random_b")),
            cipher=data.get("cipher"),
            cipher_source=data.get("cipher_source"),
            k=data.get("k"),
            r=data.get("r"),
            sensor_code=data.get("sensor_code"),
            raw_udi=data.get("raw_udi"),
            lot=data.get("lot"),
            production_date=data.get("production_date"),
            expiry_date=data.get("expiry_date"),
            query_ssn_text=data.get("query_ssn_text"),
            query_ssn_hex=data.get("query_ssn_hex"),
            setup_echoed_id=data.get("setup_echoed_id"),
            firmware_version=data.get("firmware_version"),
            firmware_algorithm_version=data.get("firmware_algorithm_version"),
            protocol_code=data.get("protocol_code"),
            version_supported=data.get("version_supported"),
            activation_mode=data.get("activation_mode"),
            activation_state=data.get("activation_state", "unknown"),
            bind_date=_deserialize_datetime(data.get("bind_date")),
            init_begin_date=_deserialize_datetime(data.get("init_begin_date")),
            init_end_date=_deserialize_datetime(data.get("init_end_date")),
            last_check_result=data.get("last_check_result"),
            last_check_field_a=data.get("last_check_field_a"),
            last_check_field_b=data.get("last_check_field_b"),
            last_check_field_c=data.get("last_check_field_c"),
            last_reset_is_bound=data.get("last_reset_is_bound"),
            last_reset_unbind_type=data.get("last_reset_unbind_type"),
            last_reset_tips=data.get("last_reset_tips"),
        )

    def get_latest_sample(self, address: str) -> StoredSample | None:
        samples = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        if not samples:
            return None
        latest = max(
            samples.values(),
            key=lambda item: (
                item.get("glucose_id", -1),
                item.get("sample_timestamp") or "",
            ),
        )
        return _deserialize_sample(latest)

    def get_sample(self, address: str, glucose_id: int) -> StoredSample | None:
        samples = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        existing = samples.get(str(glucose_id))
        if existing is None:
            return None
        return _deserialize_sample(existing)

    def iter_samples(
        self,
        address: str,
        *,
        start_id: int | None = None,
        end_id: int | None = None,
    ) -> list[StoredSample]:
        """Return archived samples for one device sorted by glucose id."""
        samples = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        result: list[StoredSample] = []
        for glucose_id_text, data in samples.items():
            glucose_id = int(glucose_id_text)
            if start_id is not None and glucose_id < start_id:
                continue
            if end_id is not None and glucose_id > end_id:
                continue
            result.append(_deserialize_sample(data))
        result.sort(key=lambda sample: (sample.glucose_id, sample.sample_timestamp))
        return result

    def has_sample_range(self, address: str, start_id: int, end_id: int) -> bool:
        """Return True when every glucose id in the closed range exists in storage."""
        if end_id < start_id:
            return True
        sample_map = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        for glucose_id in range(start_id, end_id + 1):
            if str(glucose_id) not in sample_map:
                return False
        return True

    def first_missing_sample_id(self, address: str, start_id: int, end_id: int) -> int | None:
        """Return the first glucose id missing from storage in the closed range."""
        if end_id < start_id:
            return None
        sample_map = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        for glucose_id in range(start_id, end_id + 1):
            if str(glucose_id) not in sample_map:
                return glucose_id
        return None

    def lowest_sample_id(self, address: str) -> int | None:
        """Return the oldest archived glucose id for a device."""
        sample_map = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        if not sample_map:
            return None
        return min(int(glucose_id) for glucose_id in sample_map)

    def highest_sample_id(self, address: str) -> int | None:
        """Return the newest archived glucose id for a device."""
        sample_map = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        if not sample_map:
            return None
        return max(int(glucose_id) for glucose_id in sample_map)

    def archive_progress(self, address: str) -> ArchiveProgress:
        """Summarize the currently archived glucose ids for one device."""
        sample_map = self._sample_data.get("devices", {}).get(address.upper(), {}).get("samples", {})
        if not sample_map:
            return ArchiveProgress()

        glucose_ids = sorted(int(glucose_id) for glucose_id in sample_map)
        gap_count = 0
        previous_id = glucose_ids[0]
        for glucose_id in glucose_ids[1:]:
            if glucose_id > previous_id + 1:
                gap_count += glucose_id - previous_id - 1
            previous_id = glucose_id

        return ArchiveProgress(
            sample_count=len(glucose_ids),
            earliest_glucose_id=glucose_ids[0],
            latest_glucose_id=glucose_ids[-1],
            gap_count=gap_count,
        )

    async def async_set_checkpoint(
        self,
        address: str,
        checkpoint: YuwellCheckpoint,
    ) -> None:
        async with self._lock:
            device = self._checkpoint_device_data(address)
            device.update(
                {
                    "live_anchor_id": checkpoint.live_anchor_id,
                    "live_anchor_sample_at": _serialize_datetime(checkpoint.live_anchor_sample_at),
                    "confirmed_glucose_id": checkpoint.confirmed_glucose_id,
                    "backfill_target_id": checkpoint.backfill_target_id,
                    "next_missing_glucose_id": checkpoint.next_missing_glucose_id,
                    "archive_target_id": checkpoint.archive_target_id,
                    "archive_floor_id": checkpoint.archive_floor_id,
                    "archive_floor_proven": checkpoint.archive_floor_proven,
                    "archive_next_id": checkpoint.archive_next_id,
                    "history_synced_through_id": checkpoint.history_synced_through_id,
                    "last_import_label": checkpoint.last_import_label,
                    "last_success_at": _serialize_datetime(checkpoint.last_success_at),
                    "last_connectable_advertisement_at": _serialize_datetime(
                        checkpoint.last_connectable_advertisement_at
                    ),
                }
            )
            self._checkpoint_store.async_delay_save(lambda: self._checkpoint_data, 1.0)

    async def async_set_auth_state(
        self,
        address: str,
        auth_state: YuwellAuthLifecycleState,
    ) -> None:
        async with self._lock:
            device = self._checkpoint_device_data(address)
            device["auth"] = {
                "device_communicate_id": auth_state.device_communicate_id,
                "auth_id": auth_state.auth_id,
                "random_a": _serialize_octets(auth_state.random_a),
                "random_b": _serialize_octets(auth_state.random_b),
                "cipher": auth_state.cipher,
                "cipher_source": auth_state.cipher_source,
                "k": auth_state.k,
                "r": auth_state.r,
                "sensor_code": auth_state.sensor_code,
                "raw_udi": auth_state.raw_udi,
                "lot": auth_state.lot,
                "production_date": auth_state.production_date,
                "expiry_date": auth_state.expiry_date,
                "query_ssn_text": auth_state.query_ssn_text,
                "query_ssn_hex": auth_state.query_ssn_hex,
                "setup_echoed_id": auth_state.setup_echoed_id,
                "firmware_version": auth_state.firmware_version,
                "firmware_algorithm_version": auth_state.firmware_algorithm_version,
                "protocol_code": auth_state.protocol_code,
                "version_supported": auth_state.version_supported,
                "activation_mode": auth_state.activation_mode,
                "activation_state": auth_state.activation_state,
                "bind_date": _serialize_datetime(auth_state.bind_date),
                "init_begin_date": _serialize_datetime(auth_state.init_begin_date),
                "init_end_date": _serialize_datetime(auth_state.init_end_date),
                "last_check_result": auth_state.last_check_result,
                "last_check_field_a": auth_state.last_check_field_a,
                "last_check_field_b": auth_state.last_check_field_b,
                "last_check_field_c": auth_state.last_check_field_c,
                "last_reset_is_bound": auth_state.last_reset_is_bound,
                "last_reset_unbind_type": auth_state.last_reset_unbind_type,
                "last_reset_tips": auth_state.last_reset_tips,
            }
            self._checkpoint_store.async_delay_save(lambda: self._checkpoint_data, 1.0)

    async def async_record_raw_frame(
        self,
        address: str,
        *,
        direction: str,
        kind: str,
        frame_hex: str,
        glucose_ids: list[int],
    ) -> None:
        async with self._lock:
            device = self._sample_device_data(address)
            raw_frames = device["raw_frames"]
            raw_frames.append(
                {
                    "captured_at": _serialize_datetime(dt_util.utcnow()),
                    "direction": direction,
                    "kind": kind,
                    "frame_hex": frame_hex,
                    "glucose_ids": glucose_ids,
                }
            )
            if len(raw_frames) > RAW_FRAME_LIMIT:
                del raw_frames[:-RAW_FRAME_LIMIT]
            self._sample_store.async_delay_save(lambda: self._sample_data, 1.0)

    async def async_record_samples(
        self,
        address: str,
        samples: list[StoredSample],
    ) -> None:
        if not samples:
            return

        async with self._lock:
            device = self._sample_device_data(address)
            sample_map = device["samples"]
            for sample in samples:
                key = str(sample.glucose_id)
                existing = sample_map.get(key, {})
                sample_map[key] = self._merge_sample(existing, sample)
            self._sample_store.async_delay_save(lambda: self._sample_data, 1.0)

    def _merge_sample(self, existing: dict[str, Any], sample: StoredSample) -> dict[str, Any]:
        merged = {
            "glucose_id": sample.glucose_id,
            "sample_timestamp": _serialize_datetime(sample.sample_timestamp),
            "timestamp_source": sample.timestamp_source,
            "received_at": _serialize_datetime(sample.received_at),
            "source": sample.source,
            "variant": sample.variant,
            "cipher": sample.cipher,
            "glucose_mg": sample.glucose_mg,
            "glucose_mmol": sample.glucose_mmol,
            "trend": sample.trend,
            "trend_code": sample.trend_code,
            "temperature_c": sample.temperature_c,
            "ib": sample.ib,
            "iw": sample.iw,
            "status_code": sample.status_code,
            "error_code": sample.error_code,
            "calibration_status": sample.calibration_status,
            "be_voltage_mv": sample.be_voltage_mv,
            "we_voltage_mv": sample.we_voltage_mv,
            "re_voltage_mv": sample.re_voltage_mv,
            "ce_voltage_mv": sample.ce_voltage_mv,
            "battery_mv": sample.battery_mv,
            "warn_code": sample.warn_code,
            "glucose_status": sample.glucose_status,
            "bg_count": sample.bg_count,
            "bgi_count": sample.bgi_count,
            "show_glucose": sample.show_glucose,
            "show_glucose_mg": sample.show_glucose_mg,
            "time_sample_number": sample.time_sample_number,
            "algorithm": sample.algorithm,
            "raw_frame_hex": sample.raw_frame_hex,
        }
        if existing:
            merged["received_at"] = existing.get("received_at", merged["received_at"])
            if existing.get("raw_frame_hex") and not merged["raw_frame_hex"]:
                merged["raw_frame_hex"] = existing["raw_frame_hex"]
            if existing.get("timestamp_source") == "live_observed" and sample.timestamp_source != "live_observed":
                merged["sample_timestamp"] = existing.get("sample_timestamp", merged["sample_timestamp"])
                merged["timestamp_source"] = existing.get("timestamp_source", merged["timestamp_source"])
        return merged


class YuwellDomainManager:
    """Shared state for the entire integration domain."""

    def __init__(self, hass: HomeAssistant) -> None:
        self.hass = hass
        self.storage = YuwellStorage(hass)
        self._initialize_lock = asyncio.Lock()
        self._initialized = False

    async def async_initialize(self) -> None:
        if self._initialized:
            return
        async with self._initialize_lock:
            if self._initialized:
                return
            await self.storage.async_load()
            self._initialized = True


async def async_get_manager(hass: HomeAssistant) -> YuwellDomainManager:
    domain_data = hass.data.setdefault(DOMAIN, {})
    manager = domain_data.get(_MANAGER_DATA_KEY)
    if manager is None:
        manager = YuwellDomainManager(hass)
        domain_data[_MANAGER_DATA_KEY] = manager
    await manager.async_initialize()
    return manager
