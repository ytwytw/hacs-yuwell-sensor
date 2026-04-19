from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING

from homeassistant.config_entries import ConfigEntry

if TYPE_CHECKING:
    from .coordinator import YuwellCoordinator
    from .manager import YuwellDomainManager
    from .runtime import YuwellRuntime


@dataclass(slots=True)
class YuwellCheckpoint:
    live_anchor_id: int | None = None
    live_anchor_sample_at: datetime | None = None
    confirmed_glucose_id: int | None = None
    backfill_target_id: int | None = None
    next_missing_glucose_id: int | None = None
    archive_target_id: int | None = None
    archive_floor_id: int | None = None
    archive_floor_proven: bool = False
    archive_next_id: int | None = None
    history_synced_through_id: int | None = None
    last_import_label: str | None = None
    last_success_at: datetime | None = None
    last_connectable_advertisement_at: datetime | None = None


@dataclass(slots=True)
class StoredSample:
    glucose_id: int
    sample_timestamp: datetime
    timestamp_source: str
    received_at: datetime
    source: str
    variant: str
    cipher: int
    glucose_mg: int
    glucose_mmol: float
    trend: str
    trend_code: int
    temperature_c: float
    ib: float
    iw: float
    status_code: int
    error_code: str
    calibration_status: str
    be_voltage_mv: int | None = None
    we_voltage_mv: int | None = None
    re_voltage_mv: int | None = None
    ce_voltage_mv: int | None = None
    battery_mv: int | None = None
    warn_code: int | None = None
    glucose_status: int | None = None
    bg_count: int | None = None
    bgi_count: int | None = None
    show_glucose: float | None = None
    show_glucose_mg: int | None = None
    time_sample_number: int | None = None
    algorithm: str | None = None
    raw_frame_hex: str | None = None


@dataclass(slots=True)
class YuwellAuthLifecycleState:
    device_communicate_id: str | None = None
    auth_id: str | None = None
    random_a: tuple[int, ...] | None = None
    random_b: tuple[int, ...] | None = None
    cipher: int | None = None
    cipher_source: str | None = None
    k: float | None = None
    r: float | None = None
    sensor_code: str | None = None
    raw_udi: str | None = None
    lot: str | None = None
    production_date: str | None = None
    expiry_date: str | None = None
    query_ssn_text: str | None = None
    query_ssn_hex: str | None = None
    setup_echoed_id: str | None = None
    firmware_version: str | None = None
    firmware_algorithm_version: str | None = None
    protocol_code: str | None = None
    version_supported: bool | None = None
    activation_mode: str | None = None
    activation_state: str = "unknown"
    bind_date: datetime | None = None
    init_begin_date: datetime | None = None
    init_end_date: datetime | None = None
    last_check_result: int | None = None
    last_check_field_a: float | None = None
    last_check_field_b: float | None = None
    last_check_field_c: float | None = None
    last_reset_is_bound: bool | None = None
    last_reset_unbind_type: int | None = None
    last_reset_tips: int | None = None


@dataclass(slots=True)
class YuwellDeviceState:
    address: str
    name: str
    retired: bool = False
    connected: bool = False
    protocol_state: str = "idle"
    runtime_state: str = "idle"
    latest_glucose_id: int | None = None
    latest_glucose_mg: int | None = None
    latest_sample_at: datetime | None = None
    latest_sample: StoredSample | None = None
    last_seen: datetime | None = None
    last_connectable_advertisement_at: datetime | None = None
    cipher: int | None = None
    import_state: str = "idle"
    import_requested: str | None = None
    auto_import_done: bool = False
    last_error: str | None = None
    protocol_variant: str | None = None
    compatibility: str = "compatible"
    checkpoint: YuwellCheckpoint | None = None
    auth: YuwellAuthLifecycleState = field(default_factory=YuwellAuthLifecycleState)

    @property
    def confirmed_glucose_id(self) -> int | None:
        return None if self.checkpoint is None else self.checkpoint.confirmed_glucose_id

    @property
    def backfill_target_id(self) -> int | None:
        return None if self.checkpoint is None else self.checkpoint.backfill_target_id

    @property
    def next_missing_glucose_id(self) -> int | None:
        return None if self.checkpoint is None else self.checkpoint.next_missing_glucose_id

    @property
    def archive_target_id(self) -> int | None:
        return None if self.checkpoint is None else self.checkpoint.archive_target_id

    @property
    def archive_floor_id(self) -> int | None:
        return None if self.checkpoint is None else self.checkpoint.archive_floor_id

    @property
    def archive_floor_proven(self) -> bool:
        return False if self.checkpoint is None else self.checkpoint.archive_floor_proven

    @property
    def archive_next_id(self) -> int | None:
        return None if self.checkpoint is None else self.checkpoint.archive_next_id

    @property
    def device_communicate_id(self) -> str | None:
        return self.auth.device_communicate_id

    @property
    def auth_id(self) -> str | None:
        return self.auth.auth_id

    @property
    def random_a(self) -> tuple[int, ...] | None:
        return self.auth.random_a

    @property
    def random_b(self) -> tuple[int, ...] | None:
        return self.auth.random_b

    @property
    def sensor_code(self) -> str | None:
        return self.auth.sensor_code


@dataclass(slots=True)
class YuwellRuntimeData:
    coordinator: YuwellCoordinator
    state: YuwellDeviceState
    runtime: YuwellRuntime
    manager: YuwellDomainManager


YuwellConfigEntry = ConfigEntry[YuwellRuntimeData]
