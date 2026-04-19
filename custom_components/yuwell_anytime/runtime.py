from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import logging

from bleak.exc import BleakError
from bleak_retry_connector import (
    BleakClientWithServiceCache,
    close_stale_connections_by_address,
    establish_connection,
)

from homeassistant.components import bluetooth
from homeassistant.components.bluetooth import BluetoothServiceInfoBleak
from homeassistant.core import callback
from homeassistant.helpers import entity_registry as er
from homeassistant.util import dt as dt_util

from .const import (
    CONF_RETIRED,
    CONF_PROBE_VERIFIED,
    DOMAIN,
    NOTIFY_CHARACTERISTIC_UUID,
    WRITE_CHARACTERISTIC_UUID,
)
from .ct5_protocol import (
    DecodedGlucose,
    build_check_request,
    build_check_device_reset_request,
    build_check_id_request,
    build_fast_pull_request,
    build_init_request,
    build_low_power_request,
    build_pull_glucose_request,
    build_push_ack,
    build_query_ssn_request,
    build_set_id_request,
    build_set_date_request,
    build_set_parameters_request,
    build_transmitter_version_request,
    build_unbind_request,
    decode_ct5_fast_pull_series,
    format_hex,
    parse_message,
)
from .history import HistoricalStatePoint, async_import_state_history
from .models import StoredSample, YuwellCheckpoint, YuwellDeviceState
from .probe import async_get_ble_device

_LOGGER = logging.getLogger(__name__)

CONNECT_RETRY_MIN_SECONDS = 5
CONNECT_RETRY_MAX_SECONDS = 60
ADVERTISEMENT_WAIT_SECONDS = 60
# CT5 sensors can go quiet for a minute or more between connectable advertisements,
# so a sub-minute freshness window strands reconnects after perfectly valid wakeups.
FRESH_ADVERTISEMENT_WINDOW = timedelta(minutes=4)
AVAILABILITY_GRACE_PERIOD = timedelta(minutes=15)
READY_IDLE_TIMEOUT_SECONDS = 90
NO_ANCHOR_IDLE_TIMEOUT_SECONDS = 240
PROTOCOL_STEP_TIMEOUT_SECONDS = 20
MAX_PROTOCOL_RETRIES = 2
BOOTSTRAP_STEP_TIMEOUT_SECONDS = 10
BOOTSTRAP_MAX_PROTOCOL_RETRIES = 1
RECORDER_HISTORY_REPAIR_BATCH_SIZE = 240
FAST_FAIL_BOOTSTRAP_KINDS = frozenset(
    {"transmitter_version", "check_id", "set_date", "reset_check"}
)
ARCHIVE_START_GLUCOSE_ID = 1
LATEST_FAST_PULL_BATCH_LIMIT = 10
# Decompiled CT5 fast-pull code uses 33 or 45 record windows after the
# initial catch-up request once MTU/connection priority are prepared.
ARCHIVE_FAST_PULL_BATCH_LIMIT = 33


@dataclass(slots=True)
class ImportRequest:
    label: str
    start_id: int
    end_id: int | None
    next_id: int
    imported_records: int = 0
    phase: str = "primary"


@dataclass(slots=True)
class RequestedImport:
    label: str
    sample_count: int | None
    gap_only: bool = False


@dataclass(slots=True)
class PendingResponse:
    label: str
    expected_kind: str
    payload: bytes
    protocol_state: str
    retries: int = 0


class YuwellRuntime:
    """Long-lived CT5 runtime for one Home Assistant config entry."""

    def __init__(self, hass, entry, coordinator, manager) -> None:
        self.hass = hass
        self.entry = entry
        self.coordinator = coordinator
        self.manager = manager
        self.state: YuwellDeviceState = coordinator.state

        self._task: asyncio.Task[None] | None = None
        self._client = None
        self._notify_queue: asyncio.Queue[bytes] = asyncio.Queue()
        self._write_lock = asyncio.Lock()
        self._stop_requested = False
        self._needs_reconnect = False
        self._entity_id_cache: dict[str, str | None] = {}
        self._advertisement_event = asyncio.Event()
        self._reconnect_event = asyncio.Event()
        self._cancel_bluetooth_callback: Callable[[], None] | None = None
        self._last_discovery_info: BluetoothServiceInfoBleak | None = None
        self._pending_response: PendingResponse | None = None
        self._connect_backoff_seconds = CONNECT_RETRY_MIN_SECONDS
        self._last_session_advertisement_at: datetime | None = None

        self._manual_import_request: RequestedImport | None = None
        self._last_requested_import: RequestedImport | None = None
        self._active_import: ImportRequest | None = None
        self._session_complete = False
        self._disconnect_after_low_power = False
        self._set_date_confirmed = False
        self._checkpoint_dirty = False
        self._archive_probe_low_id: int | None = None
        self._archive_probe_high_id: int | None = None
        self._history_repair_task: asyncio.Task[None] | None = None

        if self.state.checkpoint is None:
            self.state.checkpoint = YuwellCheckpoint()
        self._refresh_archive_cursor()

    async def start(self) -> None:
        """Start the background session loop."""
        if self._task is not None:
            return
        if self.state.retired:
            self._set_runtime_state("retired", protocol_state="retired", connected=False)
            return
        self._stop_requested = False
        if self._checkpoint_dirty:
            await self._async_persist_checkpoint()
        self._ensure_bluetooth_callback()
        self._set_runtime_state("waiting_for_advertisement", protocol_state="waiting_for_device")
        bluetooth.async_rediscover_address(self.hass, self.state.address)
        self._schedule_recorder_history_repair()
        self._task = self.hass.async_create_background_task(
            self._run_loop(),
            f"{DOMAIN}-{self.state.address}",
        )

    async def stop(
        self,
        *,
        runtime_state: str = "stopped",
        protocol_state: str = "stopped",
    ) -> None:
        """Stop the background session loop."""
        self._stop_requested = True
        self._needs_reconnect = False
        self._advertisement_event.set()
        if self._history_repair_task is not None:
            self._history_repair_task.cancel()
            try:
                await self._history_repair_task
            except asyncio.CancelledError:
                pass
            self._history_repair_task = None
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._cancel_bluetooth_callback is not None:
            self._cancel_bluetooth_callback()
            self._cancel_bluetooth_callback = None
        await self._async_disconnect_client()
        self._set_runtime_state(runtime_state, protocol_state=protocol_state, connected=False)

    def _ensure_bluetooth_callback(self) -> None:
        """Subscribe to HA Bluetooth events for this exact device."""
        if self._cancel_bluetooth_callback is not None:
            return

        self._cancel_bluetooth_callback = bluetooth.async_register_callback(
            self.hass,
            self._async_handle_bluetooth_advertisement,
            {"address": self.state.address, "connectable": True},
            bluetooth.BluetoothScanningMode.ACTIVE,
        )

    @callback
    def _async_handle_bluetooth_advertisement(
        self,
        service_info: BluetoothServiceInfoBleak,
        _change,
    ) -> None:
        """Capture the latest connectable advertisement for this sensor."""
        self._last_discovery_info = service_info
        self.state.last_connectable_advertisement_at = dt_util.utcnow()
        if self.state.checkpoint is not None:
            self.state.checkpoint.last_connectable_advertisement_at = (
                self.state.last_connectable_advertisement_at
            )
        if not self.state.connected:
            self.state.runtime_state = "seen"
            self.coordinator.async_touch()
        self._advertisement_event.set()

    def _set_runtime_state(
        self,
        runtime_state: str,
        *,
        protocol_state: str | None = None,
        connected: bool | None = None,
        last_error: str | None = None,
        clear_last_error: bool = False,
    ) -> None:
        self.state.runtime_state = runtime_state
        if protocol_state is not None:
            self.state.protocol_state = protocol_state
        if connected is not None:
            self.state.connected = connected
        if clear_last_error or last_error is not None:
            self.state.last_error = last_error
        self.coordinator.async_touch()

    @callback
    def _mark_gatt_verified(self) -> None:
        """Persist that this entry has completed a real CT5 protocol exchange."""
        already_verified = bool(self.entry.data.get(CONF_PROBE_VERIFIED))
        if already_verified and self.state.compatibility == "gatt_shape_verified":
            return

        self.state.compatibility = "gatt_shape_verified"
        if not already_verified:
            self.hass.config_entries.async_update_entry(
                self.entry,
                data={**self.entry.data, CONF_PROBE_VERIFIED: True},
            )
        self.coordinator.async_touch()

    def _fresh_discovery_info(
        self,
        *,
        allow_consumed_advertisement: bool = False,
    ) -> BluetoothServiceInfoBleak | None:
        if self._last_discovery_info is None or self.state.last_connectable_advertisement_at is None:
            return None
        if dt_util.utcnow() - self.state.last_connectable_advertisement_at > FRESH_ADVERTISEMENT_WINDOW:
            return None
        if (
            not allow_consumed_advertisement
            and self._last_session_advertisement_at is not None
            and self.state.last_connectable_advertisement_at == self._last_session_advertisement_at
        ):
            return None
        return self._last_discovery_info

    def _is_supported_firmware(
        self,
        version: str | None,
        year: int,
        month: int,
        day: int,
    ) -> bool | None:
        if version is None:
            return None
        if version == "V1100":
            return (year, month, day) == (2024, 10, 24)
        if version == "V1110":
            return (year, month, day) == (2025, 3, 24)
        return version in {"V1120", "V1130", "V1140"}

    async def _async_persist_auth_state(self) -> None:
        await self.manager.storage.async_set_auth_state(self.state.address, self.state.auth)

    async def _record_protocol_metadata(self, message) -> None:
        auth = self.state.auth
        changed = False

        if self.state.cipher is not None and auth.cipher != self.state.cipher:
            auth.cipher = self.state.cipher
            if auth.cipher_source is None:
                auth.cipher_source = "sample_inference"
            changed = True

        if message.transmitter_version is not None:
            version = message.transmitter_version
            supported = self._is_supported_firmware(
                version.version,
                version.year,
                version.month,
                version.day,
            )
            if auth.firmware_version != version.version:
                auth.firmware_version = version.version
                changed = True
            if auth.firmware_algorithm_version != version.algorithm_version:
                auth.firmware_algorithm_version = version.algorithm_version
                changed = True
            if auth.protocol_code != version.protocol_code:
                auth.protocol_code = version.protocol_code
                changed = True
            if auth.version_supported != supported:
                auth.version_supported = supported
                changed = True

        if message.check_response is not None:
            check = message.check_response
            if auth.last_check_result != check.result_code:
                auth.last_check_result = check.result_code
                changed = True
            if auth.last_check_field_a != check.field_a:
                auth.last_check_field_a = check.field_a
                changed = True
            if auth.last_check_field_b != check.field_b:
                auth.last_check_field_b = check.field_b
                changed = True
            if auth.last_check_field_c != check.field_c:
                auth.last_check_field_c = check.field_c
                changed = True

        if message.reset_check is not None:
            reset = message.reset_check
            if auth.last_reset_is_bound != reset.is_bound:
                auth.last_reset_is_bound = reset.is_bound
                changed = True
            if auth.last_reset_unbind_type != reset.unbind_type:
                auth.last_reset_unbind_type = reset.unbind_type
                changed = True
            if auth.last_reset_tips != reset.transmitter_tips:
                auth.last_reset_tips = reset.transmitter_tips
                changed = True

        if message.set_id_response is not None and message.set_id_response.success:
            if auth.cipher != message.set_id_response.cipher:
                auth.cipher = message.set_id_response.cipher
                changed = True
            if auth.cipher_source != "set_id":
                auth.cipher_source = "set_id"
                changed = True

        if message.query_ssn_response is not None:
            query_ssn_hex = message.query_ssn_response.decrypted_bytes.hex().upper()
            if auth.query_ssn_text != message.query_ssn_response.decrypted_text:
                auth.query_ssn_text = message.query_ssn_response.decrypted_text
                changed = True
            if auth.query_ssn_hex != query_ssn_hex:
                auth.query_ssn_hex = query_ssn_hex
                changed = True

        if message.setup_parameters is not None:
            setup = message.setup_parameters
            if auth.k != setup.k:
                auth.k = setup.k
                changed = True
            if auth.r != setup.r:
                auth.r = setup.r
                changed = True
            if auth.setup_echoed_id != setup.echoed_id:
                auth.setup_echoed_id = setup.echoed_id
                changed = True

        if changed:
            await self._async_persist_auth_state()

    def _has_gap_fill(self) -> bool:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return False
        if checkpoint.next_missing_glucose_id is None or checkpoint.backfill_target_id is None:
            return False
        return checkpoint.next_missing_glucose_id <= checkpoint.backfill_target_id

    def _has_archive_backfill(self) -> bool:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return False
        if checkpoint.archive_next_id is None or checkpoint.archive_target_id is None:
            return False
        return checkpoint.archive_next_id <= checkpoint.archive_target_id

    def _has_live_anchor(self) -> bool:
        return self.state.latest_glucose_id is not None and self.state.latest_sample_at is not None

    def _refresh_archive_cursor(self) -> bool:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return False

        before = (
            checkpoint.archive_target_id,
            checkpoint.archive_floor_id,
            checkpoint.archive_floor_proven,
            checkpoint.archive_next_id,
        )

        latest_known_id = self.state.latest_glucose_id
        if latest_known_id is None:
            latest_known_id = checkpoint.live_anchor_id
        if latest_known_id is None:
            latest_known_id = self.manager.storage.highest_sample_id(self.state.address)
        if latest_known_id is None:
            checkpoint.archive_target_id = None
            checkpoint.archive_next_id = None
            if checkpoint.archive_floor_id is None:
                checkpoint.archive_floor_id = ARCHIVE_START_GLUCOSE_ID
            changed = before != (
                checkpoint.archive_target_id,
                checkpoint.archive_floor_id,
                checkpoint.archive_floor_proven,
                checkpoint.archive_next_id,
            )
            if changed:
                self._checkpoint_dirty = True
            return changed

        checkpoint.archive_target_id = max(checkpoint.archive_target_id or latest_known_id, latest_known_id)
        if checkpoint.archive_floor_id is None:
            checkpoint.archive_floor_id = ARCHIVE_START_GLUCOSE_ID

        if not checkpoint.archive_floor_proven:
            checkpoint.archive_floor_id = ARCHIVE_START_GLUCOSE_ID

        start_id = (
            max(ARCHIVE_START_GLUCOSE_ID, checkpoint.archive_floor_id)
            if checkpoint.archive_floor_proven
            else ARCHIVE_START_GLUCOSE_ID
        )
        if checkpoint.archive_target_id < start_id:
            checkpoint.archive_next_id = None
            changed = before != (
                checkpoint.archive_target_id,
                checkpoint.archive_floor_id,
                checkpoint.archive_floor_proven,
                checkpoint.archive_next_id,
            )
            if changed:
                self._checkpoint_dirty = True
            return changed

        checkpoint.archive_next_id = self.manager.storage.first_missing_sample_id(
            self.state.address,
            start_id,
            checkpoint.archive_target_id,
        )
        changed = before != (
            checkpoint.archive_target_id,
            checkpoint.archive_floor_id,
            checkpoint.archive_floor_proven,
            checkpoint.archive_next_id,
        )
        if changed:
            self._checkpoint_dirty = True
        return changed

    def _has_resume_auth_state(self) -> bool:
        auth = self.state.auth
        return bool(
            auth.auth_id
            and auth.random_b
            and auth.cipher is not None
            and auth.activation_state
            not in {
                "waiting_version",
                "waiting_set_date",
                "waiting_set_id",
                "waiting_query_ssn",
                "awaiting_parameters",
                "waiting_set_parameters",
                "waiting_init",
                "unbinding",
                "unbound",
            }
        )

    def _should_run_first_bind_activation(self) -> bool:
        auth = self.state.auth
        if not auth.sensor_code:
            return False
        return auth.activation_state != "initialized"

    def _generate_device_communicate_id(self) -> str:
        auth = self.state.auth
        seed_source = "|".join(
            part
            for part in (
                auth.sensor_code,
                auth.raw_udi,
                self.state.address.replace(":", ""),
                self.state.name,
            )
            if part
        )
        digest = hashlib.sha1(seed_source.encode("utf-8")).hexdigest()
        digits = "".join(str(int(char, 16) % 10) for char in digest)
        device_communicate_id = digits[:12]
        if device_communicate_id.startswith("0"):
            device_communicate_id = "1" + device_communicate_id[1:]
        return device_communicate_id

    async def _ensure_auth_seed(self) -> None:
        auth = self.state.auth
        changed = False

        device_communicate_id = auth.device_communicate_id
        if (
            device_communicate_id is None
            or len(device_communicate_id) < 12
            or not device_communicate_id[:12].isdigit()
        ):
            device_communicate_id = self._generate_device_communicate_id()
            if auth.device_communicate_id != device_communicate_id:
                auth.device_communicate_id = device_communicate_id
                changed = True

        device_communicate_id = device_communicate_id[:12]
        if device_communicate_id.startswith("0"):
            device_communicate_id = "1" + device_communicate_id[1:]
            if auth.device_communicate_id != device_communicate_id:
                auth.device_communicate_id = device_communicate_id
                changed = True

        auth_id = device_communicate_id[:4]
        random_a = tuple(int(char) for char in device_communicate_id[4:8])
        random_b = tuple(int(char) for char in device_communicate_id[8:12])

        if auth.auth_id != auth_id:
            auth.auth_id = auth_id
            changed = True
        if auth.random_a != random_a:
            auth.random_a = random_a
            changed = True
        if auth.random_b != random_b:
            auth.random_b = random_b
            changed = True
        if auth.activation_mode is None:
            auth.activation_mode = "ha_seeded"
            changed = True

        if changed:
            await self._async_persist_auth_state()

    def _current_check_id_digits(self) -> tuple[int, int, int, int]:
        random_b = self.state.auth.random_b
        if random_b is None or len(random_b) != 4:
            return (0x00, 0x08, 0x08, 0x00)
        return tuple(random_b)  # type: ignore[return-value]

    def _should_try_set_date_after_failed_check_id(self) -> bool:
        """Only try the fallback when we already have evidence the link is usable."""
        return self.state.cipher is not None

    def _sync_due(self) -> bool:
        return True

    def _seconds_until_next_sync(self) -> int:
        return 0

    async def _async_wait_for_advertisement(self, timeout_seconds: int) -> bool:
        """Sleep until HA sees a fresh advertisement or the backoff window expires."""
        waiters = [
            asyncio.create_task(self._advertisement_event.wait()),
            asyncio.create_task(self._reconnect_event.wait()),
        ]
        try:
            done, pending = await asyncio.wait(
                waiters,
                timeout=min(timeout_seconds, ADVERTISEMENT_WAIT_SECONDS),
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for waiter in waiters:
                waiter.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)

        if not done:
            return False
        for waiter in pending:
            waiter.cancel()
        return True

    def _wake_notification_wait(self) -> None:
        """Wake the main session loop when a reconnect was requested locally."""
        self._notify_queue.put_nowait(b"")

    def _import_request_label(self, import_request: ImportRequest) -> str:
        """Return the label exposed in import_state for the active phase."""
        if import_request.phase == "primary" or import_request.phase == import_request.label:
            return import_request.label
        return f"{import_request.label}:{import_request.phase}"

    def _import_state_value(
        self,
        prefix: str,
        import_request: ImportRequest,
        count: int | None = None,
    ) -> str:
        """Build a consistent import_state string."""
        label = self._import_request_label(import_request)
        if count is None:
            return f"{prefix}:{label}"
        return f"{prefix}:{label}:{count}"

    def _defer_latest_catchup_to_follow_up(self) -> bool:
        active_import = self._active_import
        if active_import is None or active_import.phase != "latest_catchup":
            return False
        follow_up_import = self._build_automatic_follow_up_request()
        if follow_up_import is None:
            return False
        self._active_import = follow_up_import
        self.state.import_requested = "automatic_archive"
        self.state.import_state = self._import_state_value("queued", follow_up_import)
        self.coordinator.async_touch()
        return True

    async def _request_reconnect(self) -> None:
        """Reconnect soon so queued work can continue when the sensor is awake."""
        self._needs_reconnect = True
        self._reconnect_event.set()
        if self._client is not None and self._client.is_connected:
            await self._async_disconnect_client()
        self._wake_notification_wait()

    def _build_automatic_latest_request(self) -> ImportRequest | None:
        """Always probe for newer data first once a live timestamp anchor exists."""
        checkpoint = self.state.checkpoint
        if checkpoint is not None:
            self._refresh_archive_cursor()

        if not self._has_live_anchor():
            return None

        confirmed_id = None if checkpoint is None else checkpoint.confirmed_glucose_id
        latest_id = confirmed_id if confirmed_id is not None else self.state.latest_glucose_id
        if latest_id is None:
            return None

        next_id = latest_id + 1
        return ImportRequest(
            label="latest_catchup",
            start_id=next_id,
            end_id=None,
            next_id=next_id,
            phase="latest_catchup",
        )

    def _build_automatic_follow_up_request(self) -> ImportRequest | None:
        if self._has_gap_fill():
            return self._build_gap_fill_request()
        return self._build_automatic_archive_request()

    def _build_automatic_archive_request(self) -> ImportRequest | None:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return None
        if not self._has_live_anchor():
            return None

        self._refresh_archive_cursor()
        if checkpoint.archive_next_id is None or checkpoint.archive_target_id is None:
            return None

        return ImportRequest(
            label="archive_backfill",
            start_id=checkpoint.archive_next_id,
            end_id=checkpoint.archive_target_id,
            next_id=checkpoint.archive_next_id,
            phase="archive_backfill",
        )

    def _select_automatic_import(self, *, include_latest: bool) -> ImportRequest | None:
        if include_latest:
            latest_request = self._build_automatic_latest_request()
            if latest_request is not None:
                return latest_request
        return self._build_automatic_follow_up_request()

    def _note_archive_floor_from_records(
        self,
        import_request: ImportRequest,
        records: list[DecodedGlucose],
    ) -> None:
        checkpoint = self.state.checkpoint
        if checkpoint is None or import_request.phase != "archive_backfill" or not records:
            return
        if checkpoint.archive_floor_proven:
            return

        lowest_stored_id = self.manager.storage.lowest_sample_id(self.state.address)
        if lowest_stored_id is not None and import_request.start_id > lowest_stored_id:
            return

        first_returned_id = records[0].glucose_id
        if first_returned_id <= import_request.start_id:
            if (
                self._archive_probe_low_id is not None
                and self._archive_probe_low_id < import_request.start_id
            ):
                current_high = self._archive_probe_high_id
                if current_high is None or import_request.start_id < current_high:
                    self._archive_probe_high_id = import_request.start_id
                if (
                    self._archive_probe_high_id is not None
                    and self._archive_probe_high_id == self._archive_probe_low_id + 1
                ):
                    self._prove_archive_floor(self._archive_probe_high_id)
                    self._refresh_archive_cursor()
            return

        if checkpoint.archive_floor_id is None or first_returned_id > checkpoint.archive_floor_id:
            checkpoint.archive_floor_id = first_returned_id
        checkpoint.archive_floor_proven = True
        if checkpoint.archive_next_id is None or checkpoint.archive_next_id < checkpoint.archive_floor_id:
            checkpoint.archive_next_id = checkpoint.archive_floor_id
        self._reset_archive_floor_probe()

    def _reset_archive_floor_probe(self) -> None:
        self._archive_probe_low_id = None
        self._archive_probe_high_id = None

    def _archive_floor_probe_upper_bound(self) -> int | None:
        checkpoint = self.state.checkpoint
        stored_floor = self.manager.storage.lowest_sample_id(self.state.address)
        if stored_floor is not None:
            return stored_floor
        for candidate in (
            None if checkpoint is None else checkpoint.confirmed_glucose_id,
            self.state.latest_glucose_id,
            None if checkpoint is None else checkpoint.live_anchor_id,
            None if checkpoint is None else checkpoint.archive_target_id,
        ):
            if candidate is not None:
                return candidate
        return None

    def _prove_archive_floor(self, floor_id: int) -> None:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return

        floor_id = max(ARCHIVE_START_GLUCOSE_ID, floor_id)
        if checkpoint.archive_floor_id != floor_id:
            checkpoint.archive_floor_id = floor_id
            self._checkpoint_dirty = True
        if not checkpoint.archive_floor_proven:
            checkpoint.archive_floor_proven = True
            self._checkpoint_dirty = True
        if checkpoint.archive_next_id is None or checkpoint.archive_next_id < floor_id:
            checkpoint.archive_next_id = floor_id
            self._checkpoint_dirty = True
        self._reset_archive_floor_probe()

    def _advance_archive_floor_probe_from_empty(self, import_request: ImportRequest) -> str | None:
        checkpoint = self.state.checkpoint
        if checkpoint is None or import_request.phase != "archive_backfill":
            return None
        if checkpoint.archive_floor_proven or import_request.end_id is None:
            return None

        upper_bound = self._archive_probe_high_id
        if upper_bound is None:
            upper_bound = self._archive_floor_probe_upper_bound()
        if upper_bound is None:
            return None

        upper_bound = min(upper_bound, import_request.end_id)
        low_id = max(
            self._archive_probe_low_id or (ARCHIVE_START_GLUCOSE_ID - 1),
            import_request.start_id,
        )
        if upper_bound <= low_id:
            return None

        self._archive_probe_low_id = low_id
        self._archive_probe_high_id = upper_bound
        if upper_bound == low_id + 1:
            self._prove_archive_floor(upper_bound)
            self._refresh_archive_cursor()
            return "resolved_floor"

        next_probe = low_id + ((upper_bound - low_id) // 2)
        if next_probe <= low_id:
            next_probe = low_id + 1
        if next_probe >= upper_bound:
            next_probe = upper_bound - 1
        if next_probe <= low_id or next_probe >= upper_bound:
            self._prove_archive_floor(upper_bound)
            self._refresh_archive_cursor()
            return "resolved_floor"

        import_request.start_id = next_probe
        import_request.next_id = next_probe
        import_request.imported_records = 0
        return "retry_probe"

    def _next_archive_floor_probe_id(self) -> int | None:
        checkpoint = self.state.checkpoint
        if checkpoint is None or checkpoint.archive_floor_proven:
            return None
        low_id = self._archive_probe_low_id
        high_id = self._archive_probe_high_id
        if low_id is None or high_id is None or high_id <= low_id + 1:
            return None

        next_probe = low_id + ((high_id - low_id) // 2)
        if next_probe <= low_id:
            next_probe = low_id + 1
        if next_probe >= high_id:
            next_probe = high_id - 1
        if next_probe <= low_id or next_probe >= high_id:
            return None
        return next_probe

    def _build_latest_sync_request(
        self,
        requested: RequestedImport,
    ) -> ImportRequest | None:
        """Fetch anything newer than the currently known live anchor first."""
        latest_id = self.state.latest_glucose_id
        if latest_id is None and self.state.checkpoint is not None:
            latest_id = self.state.checkpoint.live_anchor_id
        if latest_id is None:
            return None
        next_id = latest_id + 1
        return ImportRequest(
            label=requested.label,
            start_id=next_id,
            end_id=None,
            next_id=next_id,
            phase="latest_sync",
        )

    def _build_requested_history_import(
        self,
        requested: RequestedImport,
    ) -> ImportRequest | None:
        """Backfill the requested history window after the latest sync phase."""
        latest_id = self.state.latest_glucose_id
        if latest_id is None:
            return None

        start_id = (
            ARCHIVE_START_GLUCOSE_ID
            if requested.sample_count is None
            else max(ARCHIVE_START_GLUCOSE_ID, latest_id - requested.sample_count + 1)
        )
        checkpoint = self.state.checkpoint
        if (
            requested.sample_count is None
            and checkpoint is not None
            and checkpoint.archive_floor_proven
            and checkpoint.archive_floor_id is not None
        ):
            start_id = max(start_id, checkpoint.archive_floor_id)
        end_id = latest_id
        gap_request = self._build_gap_fill_request()
        if gap_request is not None:
            start_id = min(start_id, gap_request.start_id)
            end_id = max(end_id, gap_request.end_id)

        first_missing_id = self.manager.storage.first_missing_sample_id(
            self.state.address,
            start_id,
            end_id,
        )
        if first_missing_id is None:
            return None

        return ImportRequest(
            label=requested.label,
            start_id=first_missing_id,
            end_id=end_id,
            next_id=first_missing_id,
            phase="history",
        )

    def _build_requested_gap_fill_import(
        self,
        requested: RequestedImport,
    ) -> ImportRequest | None:
        """Fetch only the currently known missing range after syncing the latest data."""
        gap_request = self._build_gap_fill_request()
        if gap_request is None:
            return None
        return ImportRequest(
            label=requested.label,
            start_id=gap_request.start_id,
            end_id=gap_request.end_id,
            next_id=gap_request.next_id,
            phase="gap_fill",
        )

    def _is_import_range_satisfied(self, import_request: ImportRequest) -> bool:
        if import_request.end_id is None:
            return False
        return self.manager.storage.has_sample_range(
            self.state.address,
            max(ARCHIVE_START_GLUCOSE_ID, import_request.start_id),
            import_request.end_id,
        )

    def _complete_import(self, import_request: ImportRequest) -> None:
        completed_label = import_request.label
        if import_request.label in {"latest_catchup", "gap_fill", "archive_backfill"}:
            completed_label = "automatic_archive"
        if self._manual_import_request is not None and import_request.phase in {
            "latest_sync",
            "history",
            "gap_fill",
        }:
            completed_label = self._manual_import_request.label
            self._manual_import_request = None
        self.state.import_requested = None
        self.state.import_state = f"complete:{completed_label}"
        self._active_import = None
        self._reset_archive_floor_probe()
        self.coordinator.async_touch()

    def _mark_import_retry(self, import_request: ImportRequest) -> None:
        self.state.import_state = self._import_state_value(
            "retrying",
            import_request,
            import_request.imported_records,
        )
        self.coordinator.async_touch()

    async def _wake_for_queued_work(self) -> None:
        if self._stop_requested:
            return
        if (
            self._client is not None
            and self._client.is_connected
            and self._active_import is not None
            and self.state.import_state.startswith("importing:")
        ):
            return
        await self._request_reconnect()

    async def request_import(
        self,
        count: int | None,
        label: str,
        *,
        gap_only: bool = False,
    ) -> None:
        """Queue or start an import request for this sensor."""
        requested = RequestedImport(label=label, sample_count=count, gap_only=gap_only)
        self._last_requested_import = requested
        self._manual_import_request = requested

        checkpoint = self.state.checkpoint
        if checkpoint is not None:
            checkpoint.last_import_label = label
            await self._async_persist_checkpoint()

        if self.state.latest_glucose_id is None or self.state.latest_sample_at is None:
            self.state.import_requested = label
            self.state.import_state = "waiting_for_anchor"
            self.coordinator.async_touch()
            await self._wake_for_queued_work()
            return

        self._active_import = self._build_latest_sync_request(requested)
        if self._active_import is None:
            self.state.import_requested = label
            self.state.import_state = "waiting_for_anchor"
            self.coordinator.async_touch()
            await self._wake_for_queued_work()
            return
        self.state.import_requested = label
        self.state.import_state = self._import_state_value("queued", self._active_import)
        self.coordinator.async_touch()
        await self._wake_for_queued_work()

    async def resume_import(self) -> None:
        """Resume the last requested or queued import."""
        if self._active_import is not None:
            self.state.import_state = self._import_state_value("queued", self._active_import)
            self.coordinator.async_touch()
            await self._wake_for_queued_work()
            return

        if self._manual_import_request is not None:
            if self.state.latest_glucose_id is None or self.state.latest_sample_at is None:
                self.state.import_state = "waiting_for_anchor"
            else:
                self._active_import = self._build_latest_sync_request(self._manual_import_request)
                if self._active_import is not None:
                    self.state.import_state = self._import_state_value("queued", self._active_import)
            self.coordinator.async_touch()
            await self._wake_for_queued_work()
            return

        if self._last_requested_import is None:
            return
        await self.request_import(
            self._last_requested_import.sample_count,
            self._last_requested_import.label,
            gap_only=self._last_requested_import.gap_only,
        )

    async def async_set_activation_context(
        self,
        *,
        sensor_code: str | None = None,
        raw_udi: str | None = None,
        lot: str | None = None,
        production_date: str | None = None,
        expiry_date: str | None = None,
        k: float | None = None,
        r: float | None = None,
        device_communicate_id: str | None = None,
    ) -> None:
        auth = self.state.auth
        changed = False

        for field_name, value in (
            ("sensor_code", sensor_code.upper() if sensor_code is not None else None),
            ("raw_udi", raw_udi),
            ("lot", lot),
            ("production_date", production_date),
            ("expiry_date", expiry_date),
            ("device_communicate_id", device_communicate_id),
        ):
            if value is None or getattr(auth, field_name) == value:
                continue
            setattr(auth, field_name, value)
            changed = True

        if k is not None and auth.k != k:
            auth.k = k
            changed = True
        if r is not None and auth.r != r:
            auth.r = r
            changed = True

        if auth.sensor_code is not None and auth.activation_state in {"unknown", "unbound"}:
            auth.activation_state = "seeded"
            changed = True
        if auth.sensor_code is not None and auth.activation_mode != "manual_package_seeded":
            auth.activation_mode = "manual_package_seeded"
            changed = True
        if auth.sensor_code is None and auth.activation_mode is None:
            auth.activation_mode = "already_activated"
            changed = True

        if changed:
            await self._async_persist_auth_state()
        await self._request_reconnect()

    async def async_retry_activation(self) -> None:
        auth = self.state.auth
        if auth.sensor_code is None:
            return
        if auth.activation_state != "initialized":
            auth.activation_state = "seeded"
            await self._async_persist_auth_state()
        await self._request_reconnect()

    async def async_set_retired(self, retired: bool) -> None:
        retired = bool(retired)
        if self.state.retired == retired:
            return

        self.hass.config_entries.async_update_entry(
            self.entry,
            data={**self.entry.data, CONF_RETIRED: retired},
        )
        self.state.retired = retired
        if retired:
            await self.stop(runtime_state="retired", protocol_state="retired")
            return

        await self.start()

    async def async_reset_archive_counters(self) -> None:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            checkpoint = YuwellCheckpoint()
            self.state.checkpoint = checkpoint

        checkpoint.archive_floor_id = ARCHIVE_START_GLUCOSE_ID
        checkpoint.archive_floor_proven = False
        checkpoint.archive_next_id = ARCHIVE_START_GLUCOSE_ID
        checkpoint.archive_target_id = None
        self._reset_archive_floor_probe()
        self._active_import = None
        self.state.import_requested = "automatic_archive"
        self.state.import_state = "queued:automatic_archive"
        self._checkpoint_dirty = True
        self.coordinator.async_touch()
        await self._async_persist_checkpoint()
        await self._request_reconnect()

    def _schedule_recorder_history_repair(self) -> None:
        if self._history_repair_task is not None and not self._history_repair_task.done():
            return
        self._history_repair_task = self.hass.async_create_background_task(
            self._async_run_recorder_history_repair(),
            f"{DOMAIN}-{self.state.address}-recorder-repair",
        )

    async def _async_run_recorder_history_repair(self) -> None:
        try:
            await self.async_reconcile_recorder_history()
        except Exception:
            _LOGGER.exception(
                "Unexpected recorder history repair failure for %s",
                self.state.address,
            )

    async def async_reconcile_recorder_history(self, *, force_full_scan: bool = False) -> int:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return 0

        entity_id = self._resolve_glucose_entity_id()
        if entity_id is None:
            return 0

        highest_sample_id = self.manager.storage.highest_sample_id(self.state.address)
        if highest_sample_id is None:
            return 0

        if force_full_scan or checkpoint.history_synced_through_id is None:
            start_id = self.manager.storage.lowest_sample_id(self.state.address)
        else:
            if highest_sample_id <= checkpoint.history_synced_through_id:
                return 0
            start_id = checkpoint.history_synced_through_id + 1

        if start_id is None:
            return 0

        stored_samples = self.manager.storage.iter_samples(
            self.state.address,
            start_id=start_id,
            end_id=highest_sample_id,
        )
        if not stored_samples:
            return 0

        recorded_ids = await self._async_fetch_recorded_glucose_ids(
            entity_id=entity_id,
            start_time=stored_samples[0].sample_timestamp - timedelta(seconds=1),
            end_time=stored_samples[-1].sample_timestamp + timedelta(seconds=1),
        )
        missing_samples = [
            sample for sample in stored_samples if sample.glucose_id not in recorded_ids
        ]
        if missing_samples:
            await self._async_replay_stored_glucose_history(
                entity_id=entity_id,
                samples=missing_samples,
            )

        synced_through_id = highest_sample_id
        if checkpoint.history_synced_through_id != synced_through_id:
            checkpoint.history_synced_through_id = synced_through_id
            self._checkpoint_dirty = True
            await self._async_persist_checkpoint()
        return len(missing_samples)

    async def _async_fetch_recorded_glucose_ids(
        self,
        *,
        entity_id: str,
        start_time: datetime,
        end_time: datetime,
    ) -> set[int]:
        try:
            from homeassistant.components.recorder.history import get_significant_states
        except ImportError:
            _LOGGER.debug(
                "Recorder history APIs unavailable; cannot reconcile archived history for %s",
                self.state.address,
            )
            return set()

        def _load_history() -> dict[str, list[object]]:
            return get_significant_states(
                self.hass,
                start_time,
                end_time=end_time,
                entity_ids=[entity_id],
                include_start_time_state=False,
                significant_changes_only=False,
                minimal_response=False,
                no_attributes=False,
            )

        try:
            history = await self.hass.async_add_executor_job(_load_history)
        except Exception:
            _LOGGER.exception(
                "Failed to inspect recorder history for %s while reconciling %s",
                entity_id,
                self.state.address,
            )
            return set()

        recorded_ids: set[int] = set()
        for state in history.get(entity_id, []):
            attrs = getattr(state, "attributes", None)
            if attrs is None and isinstance(state, dict):
                attrs = state.get("attributes", {})
            if attrs is None:
                continue
            glucose_id = attrs.get("glucose_id")
            if isinstance(glucose_id, int):
                recorded_ids.add(glucose_id)
            elif isinstance(glucose_id, str) and glucose_id.isdigit():
                recorded_ids.add(int(glucose_id))
        return recorded_ids

    async def _async_replay_stored_glucose_history(
        self,
        *,
        entity_id: str,
        samples: list[StoredSample],
    ) -> None:
        for start in range(0, len(samples), RECORDER_HISTORY_REPAIR_BATCH_SIZE):
            batch = samples[start : start + RECORDER_HISTORY_REPAIR_BATCH_SIZE]
            points = [
                HistoricalStatePoint(
                    timestamp=sample.sample_timestamp,
                    state=str(sample.glucose_mg),
                    attributes=self._glucose_attributes_from_stored_sample(sample),
                )
                for sample in batch
            ]
            await async_import_state_history(self.hass, entity_id, points)
        await self._async_restore_live_glucose_entity_state(entity_id)

    async def _async_restore_live_glucose_entity_state(self, entity_id: str) -> None:
        sample = self.state.latest_sample
        if sample is None or self.state.latest_glucose_mg is None:
            return
        self.hass.states.async_set(
            entity_id,
            str(self.state.latest_glucose_mg),
            self._glucose_attributes_from_stored_sample(sample),
            force_update=True,
        )
        self.coordinator.async_touch()
        await self.hass.async_block_till_done()

    def _glucose_attributes_from_stored_sample(self, sample: StoredSample) -> dict[str, object]:
        attrs: dict[str, object] = {
            "friendly_name": f"{self.state.name} Glucose",
            "unit_of_measurement": "mg/dL",
            "state_class": "measurement",
            "glucose_id": sample.glucose_id,
            "glucose_mmol": sample.glucose_mmol,
            "trend": sample.trend,
            "trend_code": sample.trend_code,
            "temperature_c": sample.temperature_c,
            "ib": sample.ib,
            "iw": sample.iw,
            "status_code": sample.status_code,
            "error_code": sample.error_code,
            "calibration_status": sample.calibration_status,
            "variant": sample.variant,
            "cipher": sample.cipher,
            "warn_code": sample.warn_code,
            "glucose_status": sample.glucose_status,
            "bg_count": sample.bg_count,
            "bgi_count": sample.bgi_count,
            "show_glucose": sample.show_glucose,
            "show_glucose_mg": sample.show_glucose_mg,
            "time_sample_number": sample.time_sample_number,
            "algorithm": sample.algorithm,
            "timestamp_source": sample.timestamp_source,
            "source": sample.source,
        }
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

    def _build_gap_fill_request(self) -> ImportRequest | None:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return None
        if checkpoint.next_missing_glucose_id is None or checkpoint.backfill_target_id is None:
            return None
        return ImportRequest(
            label="gap_fill",
            start_id=checkpoint.next_missing_glucose_id,
            end_id=checkpoint.backfill_target_id,
            next_id=checkpoint.next_missing_glucose_id,
            phase="gap_fill",
        )

    def _build_scheduled_sync_request(self) -> ImportRequest | None:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return None
        last_read_id = checkpoint.confirmed_glucose_id
        if last_read_id is None:
            last_read_id = self.state.latest_glucose_id
        if last_read_id is None:
            return None
        next_id = last_read_id + 1
        return ImportRequest(
            label="scheduled_15m",
            start_id=next_id,
            end_id=None,
            next_id=next_id,
        )

    async def _run_loop(self) -> None:
        while not self._stop_requested:
            self._advertisement_event.clear()
            if (
                self.state.auth.activation_state == "awaiting_parameters"
                and (self.state.auth.k is None or self.state.auth.r is None)
            ):
                self._set_runtime_state(
                    "waiting_for_activation_parameters",
                    protocol_state="awaiting_parameters",
                    connected=False,
                )
                await self._async_wait_for_advertisement(CONNECT_RETRY_MAX_SECONDS)
                continue
            discovery_info = self._fresh_discovery_info(
                allow_consumed_advertisement=self._needs_reconnect,
            )
            if discovery_info is None:
                protocol_state = (
                    "seen"
                    if self.state.last_connectable_advertisement_at is not None
                    and dt_util.utcnow() - self.state.last_connectable_advertisement_at
                    <= AVAILABILITY_GRACE_PERIOD
                    else "waiting_for_device"
                )
                self._set_runtime_state(
                    "waiting_for_advertisement",
                    protocol_state=protocol_state,
                    connected=False,
                )
                bluetooth.async_rediscover_address(self.hass, self.state.address)
                saw_advertisement = await self._async_wait_for_advertisement(
                    self._connect_backoff_seconds
                )
                if saw_advertisement:
                    self._connect_backoff_seconds = CONNECT_RETRY_MIN_SECONDS
                else:
                    self._connect_backoff_seconds = min(
                        self._connect_backoff_seconds * 2,
                        CONNECT_RETRY_MAX_SECONDS,
                    )
                continue

            self._notify_queue = asyncio.Queue()
            self._needs_reconnect = False
            self._reconnect_event.clear()
            self._pending_response = None
            self._session_complete = False
            self._disconnect_after_low_power = False

            discovery_info = self._fresh_discovery_info(
                allow_consumed_advertisement=self._needs_reconnect,
            )
            if discovery_info is None:
                continue
            self._last_session_advertisement_at = self.state.last_connectable_advertisement_at
            ble_device = await async_get_ble_device(
                self.hass,
                self.state.address,
                discovery_info,
                allow_last_service_info=False,
                prefer_discovery_only=True,
            )
            if ble_device is None:
                continue

            try:
                await close_stale_connections_by_address(self.state.address)
                self._client = await establish_connection(
                    BleakClientWithServiceCache,
                    ble_device,
                    self.state.name,
                    use_services_cache=False,
                )
                self._connect_backoff_seconds = CONNECT_RETRY_MIN_SECONDS
                self._set_runtime_state(
                    "connected",
                    protocol_state="connected",
                    connected=True,
                    clear_last_error=True,
                )
                self._set_date_confirmed = False

                await self._client.start_notify(
                    NOTIFY_CHARACTERISTIC_UUID,
                    self._notification_handler,
                )
                await asyncio.sleep(1)
                if (
                    self.state.auth.activation_state == "unbinding"
                    and self.state.auth.auth_id is not None
                ):
                    self._set_runtime_state(
                        "optional_unbind_or_wear_end",
                        protocol_state="waiting_unbind",
                        connected=True,
                    )
                    await self._send_protocol_command(
                        build_unbind_request(self.state.auth.auth_id),
                        "unbind",
                        expected_kind="unbind",
                        protocol_state="waiting_unbind",
                    )
                elif self._should_run_first_bind_activation():
                    await self._ensure_auth_seed()
                    self.state.auth.activation_state = "waiting_version"
                    await self._async_persist_auth_state()
                    self._set_runtime_state(
                        "first_bind_activation",
                        protocol_state="waiting_version",
                        connected=True,
                    )
                    await self._send_protocol_command(
                        build_transmitter_version_request(),
                        "version",
                        expected_kind="transmitter_version",
                        protocol_state="waiting_version",
                    )
                else:
                    self._set_runtime_state(
                        "bound_bootstrap",
                        protocol_state="waiting_check_id",
                        connected=True,
                    )
                    await self._send_protocol_command(
                        build_check_id_request(self._current_check_id_digits()),
                        "check_id",
                        expected_kind="check_id",
                        protocol_state="waiting_check_id",
                    )

                while (
                    not self._stop_requested
                    and not self._needs_reconnect
                    and not self._session_complete
                    and self._client is not None
                    and self._client.is_connected
                ):
                    try:
                        raw = await asyncio.wait_for(
                            self._notify_queue.get(),
                            timeout=self._current_wait_timeout(),
                        )
                    except asyncio.TimeoutError:
                        if await self._handle_wait_timeout():
                            continue
                        raise
                    if not raw:
                        continue
                    await self._handle_notification(raw)
            except asyncio.TimeoutError:
                if (
                    self.state.last_error is None
                    and (self._has_live_anchor() or self._active_import is not None)
                ):
                    self.state.last_error = "session_idle_timeout"
                _LOGGER.debug("Notification timeout for %s", self.state.address)
            except BleakError as exc:
                self.state.last_error = str(exc)
                _LOGGER.debug("BLE error for %s: %s", self.state.address, exc, exc_info=True)
            except Exception as exc:  # noqa: BLE001
                self.state.last_error = str(exc)
                _LOGGER.exception("Unexpected Yuwell runtime error for %s", self.state.address)
            finally:
                await self._async_disconnect_client()
                self._pending_response = None
                self.state.connected = False
                if (
                    self._active_import is not None
                    and not self.state.import_state.startswith("complete:")
                    and not self.state.import_state.startswith("error:")
                ):
                    if self._is_import_range_satisfied(self._active_import):
                        self._complete_import(self._active_import)
                    else:
                        if not self._stop_requested and not self._session_complete:
                            self._needs_reconnect = True
                        if not self._defer_latest_catchup_to_follow_up():
                            self._mark_import_retry(self._active_import)
                if self._stop_requested:
                    self._set_runtime_state("stopped", protocol_state="stopped", connected=False)
                elif self._needs_reconnect:
                    self._set_runtime_state(
                        "reconnecting",
                        protocol_state="reconnecting",
                        connected=False,
                    )
                else:
                    self._set_runtime_state(
                        "waiting_for_advertisement",
                        protocol_state="disconnected",
                        connected=False,
                    )
                if self._needs_reconnect:
                    self._connect_backoff_seconds = CONNECT_RETRY_MIN_SECONDS
                elif self._session_complete:
                    self._connect_backoff_seconds = CONNECT_RETRY_MIN_SECONDS
                else:
                    self._connect_backoff_seconds = min(
                        self._connect_backoff_seconds * 2,
                        CONNECT_RETRY_MAX_SECONDS,
                    )

            if not self._stop_requested:
                await asyncio.sleep(1 if self._needs_reconnect else 0)

    def _current_wait_timeout(self) -> int:
        if self._pending_response is not None:
            return self._protocol_step_timeout_seconds(self._pending_response)
        if not self._has_live_anchor() and self._active_import is None:
            return NO_ANCHOR_IDLE_TIMEOUT_SECONDS
        return READY_IDLE_TIMEOUT_SECONDS

    async def _handle_wait_timeout(self) -> bool:
        pending = self._pending_response
        if pending is None:
            if not self._has_live_anchor() and self._active_import is None:
                self.state.import_state = "waiting_for_anchor"
                self.coordinator.async_touch()
                return False
            self.state.last_error = "session_idle_timeout"
            return False

        if pending.retries >= self._protocol_step_retry_limit(pending):
            if pending.expected_kind == "set_date" and self._can_skip_set_date_ack():
                self.state.last_error = "set_date_timeout_fallback"
                self._set_date_confirmed = True
                self._pending_response = None
                if self._active_import is not None:
                    await self._send_next_fast_pull()
                    return True
                if self._has_live_anchor():
                    self._active_import = self._select_automatic_import(include_latest=True)
                    if self._active_import is not None:
                        if self._manual_import_request is None:
                            self.state.import_requested = "automatic_archive"
                        self.state.import_state = self._import_state_value("queued", self._active_import)
                        self.coordinator.async_touch()
                        await self._send_next_fast_pull()
                        return True
            self.state.last_error = f"step_timeout:{pending.label}"
            self._needs_reconnect = True
            return False

        pending.retries += 1
        self.state.protocol_state = f"retrying:{pending.label}:{pending.retries}"
        self.coordinator.async_touch()
        await self._write_command(pending.payload, f"{pending.label}:retry{pending.retries}")
        return True

    def _protocol_step_timeout_seconds(self, pending: PendingResponse) -> int:
        if pending.expected_kind in FAST_FAIL_BOOTSTRAP_KINDS:
            return BOOTSTRAP_STEP_TIMEOUT_SECONDS
        return PROTOCOL_STEP_TIMEOUT_SECONDS

    def _protocol_step_retry_limit(self, pending: PendingResponse) -> int:
        if pending.expected_kind in FAST_FAIL_BOOTSTRAP_KINDS:
            return BOOTSTRAP_MAX_PROTOCOL_RETRIES
        return MAX_PROTOCOL_RETRIES

    def _can_skip_set_date_ack(self) -> bool:
        if self.state.runtime_state == "first_bind_activation":
            return False
        return self._active_import is not None or self._has_live_anchor() or self.state.cipher is not None

    async def _async_disconnect_client(self) -> None:
        client = self._client
        self._client = None
        if client is None:
            return
        try:
            if client.is_connected:
                await client.disconnect()
        except Exception:  # noqa: BLE001
            _LOGGER.debug("Ignoring disconnect failure for %s", self.state.address, exc_info=True)

    def _notification_handler(self, _characteristic, data: bytearray) -> None:
        raw = bytes(data)
        self.hass.loop.call_soon_threadsafe(self._notify_queue.put_nowait, raw)

    async def _handle_notification(self, raw: bytes) -> None:
        message = parse_message(
            raw,
            cipher=self.state.cipher,
            auto_infer_cipher=self.state.cipher is None,
            random_a=self.state.random_a,
        )
        glucose_ids = [record.glucose_id for record in message.glucose_records]
        await self.manager.storage.async_record_raw_frame(
            self.state.address,
            direction="rx",
            kind=message.kind,
            frame_hex=format_hex(raw),
            glucose_ids=glucose_ids,
        )

        if self.state.cipher is None and message.candidate_ciphers:
            self.state.cipher = message.candidate_ciphers[0]
            if self.state.auth.cipher != self.state.cipher:
                self.state.auth.cipher = self.state.cipher
                self.state.auth.cipher_source = "sample_inference"
                await self._async_persist_auth_state()
        if (
            self._pending_response is not None
            and message.protocol_valid
            and message.kind == self._pending_response.expected_kind
        ):
            self._pending_response = None

        if message.protocol_valid:
            self._mark_gatt_verified()

        await self._record_protocol_metadata(message)
        self.state.last_seen = dt_util.utcnow()
        self.state.last_error = None

        if message.kind == "transmitter_version" and message.protocol_valid:
            if self.state.runtime_state == "first_bind_activation":
                self.state.auth.activation_state = "waiting_set_date"
                await self._async_persist_auth_state()
                if self.state.auth.version_supported is False:
                    self.state.last_error = "unsupported_firmware"
                    self._session_complete = True
                    return
                await self._send_protocol_command(
                    build_set_date_request(dt_util.now()),
                    "set_date",
                    expected_kind="set_date",
                    protocol_state="waiting_set_date_activation",
                )
                return

        if message.kind == "check_id" and message.protocol_valid:
            if len(raw) >= 6 and raw[5] == 0x01:
                await self._send_protocol_command(
                    build_set_date_request(dt_util.now()),
                    "set_date",
                    expected_kind="set_date",
                    protocol_state="waiting_set_date",
                )
                return

            if self._should_try_set_date_after_failed_check_id():
                self.state.last_error = "check_id_failed:set_date_fallback"
                await self._send_protocol_command(
                    build_set_date_request(dt_util.now()),
                    "set_date",
                    expected_kind="set_date",
                    protocol_state="waiting_set_date_fallback",
                )
                return

            self.state.last_error = "check_id_failed"
            await self._send_protocol_command(
                build_check_device_reset_request(),
                "reset_check",
                expected_kind="reset_check",
                protocol_state="waiting_reset_check",
            )
            return

        if message.kind == "set_date" and message.protocol_valid:
            self._set_date_confirmed = True
            if self.state.runtime_state == "first_bind_activation":
                await self._ensure_auth_seed()
                self.state.auth.activation_state = "waiting_set_id"
                await self._async_persist_auth_state()
                if self.state.auth.random_a is None or self.state.auth.random_b is None:
                    self.state.last_error = "missing_auth_seed"
                    self._session_complete = True
                    return
                await self._send_protocol_command(
                    build_set_id_request(self.state.auth.random_a, self.state.auth.random_b),
                    "set_id",
                    expected_kind="set_id",
                    protocol_state="waiting_set_id",
                )
                return

            if self._active_import is None:
                if (
                    self._manual_import_request is not None
                    and self.state.latest_glucose_id is not None
                    and self.state.latest_sample_at is not None
                ):
                    self._active_import = self._build_latest_sync_request(self._manual_import_request)
                else:
                    self._active_import = self._select_automatic_import(include_latest=True)
                if self._active_import is not None:
                    if self._manual_import_request is None:
                        self.state.import_requested = "automatic_archive"
                    self.state.import_state = self._import_state_value("queued", self._active_import)
                    self.coordinator.async_touch()

            if self._active_import is not None:
                await self._send_next_fast_pull()
            elif not self._has_live_anchor():
                self.state.import_requested = "automatic_archive"
                self.state.import_state = "waiting_for_anchor"
                self._set_runtime_state(
                    "waiting_for_live_anchor",
                    protocol_state="ready_waiting_live_anchor",
                    connected=True,
                )
            else:
                await self._send_protocol_command(
                    build_check_device_reset_request(),
                    "reset_check",
                    expected_kind="reset_check",
                    protocol_state="waiting_reset_check",
                )
            return

        if message.kind == "set_id" and message.protocol_valid:
            if self.state.runtime_state == "first_bind_activation":
                self.state.auth.activation_state = "waiting_query_ssn"
                await self._async_persist_auth_state()
                await self._send_protocol_command(
                    build_query_ssn_request(),
                    "query_ssn",
                    expected_kind="query_ssn",
                    protocol_state="waiting_query_ssn",
                )
                return

        if message.kind == "query_ssn" and message.protocol_valid:
            if self.state.runtime_state == "first_bind_activation":
                auth = self.state.auth
                if auth.k is None or auth.r is None or auth.auth_id is None or auth.cipher is None:
                    auth.activation_state = "awaiting_parameters"
                    await self._async_persist_auth_state()
                    self.state.last_error = "missing_query_ssn_decoder"
                    self._session_complete = True
                    return
                auth.activation_state = "waiting_set_parameters"
                await self._async_persist_auth_state()
                await self._send_protocol_command(
                    build_set_parameters_request(auth.k, auth.r, auth.cipher, auth.auth_id),
                    "set_parameters",
                    expected_kind="set_parameters",
                    protocol_state="waiting_set_parameters",
                )
                return

        if message.kind == "set_parameters" and message.protocol_valid:
            if self.state.runtime_state == "first_bind_activation":
                self.state.auth.activation_state = "waiting_init"
                await self._async_persist_auth_state()
                await self._send_protocol_command(
                    build_init_request(),
                    "init",
                    expected_kind="init",
                    protocol_state="waiting_init",
                )
                return

        if message.kind == "init" and message.protocol_valid:
            if self.state.runtime_state == "first_bind_activation":
                now = dt_util.utcnow()
                self.state.auth.bind_date = now
                self.state.auth.init_begin_date = now
                self.state.auth.init_end_date = now + timedelta(hours=1)
                self.state.auth.activation_state = "initialized"
                await self._async_persist_auth_state()
                self._disconnect_after_low_power = True
                await self._send_protocol_command(
                    build_low_power_request(),
                    "low_power",
                    expected_kind="low_power",
                    protocol_state="waiting_low_power",
                )
                return

        if message.kind == "fast_pull" and message.protocol_valid:
            await self._handle_fast_pull(raw)
            return

        if message.kind == "reset_check" and message.protocol_valid:
            if message.reset_check is not None and not message.reset_check.is_bound:
                auth_id = self.state.auth.auth_id
                if auth_id is not None:
                    self.state.auth.activation_state = "unbinding"
                    await self._async_persist_auth_state()
                    await self._send_protocol_command(
                        build_unbind_request(auth_id),
                        "unbind",
                        expected_kind="unbind",
                        protocol_state="waiting_unbind",
                    )
                    return
                self.state.last_error = "reset_requires_unbind"
                self._session_complete = True
                return
            await self._send_protocol_command(
                build_low_power_request(),
                "low_power",
                expected_kind="low_power",
                protocol_state="waiting_low_power",
            )
            return

        if message.kind == "unbind" and message.protocol_valid:
            self.state.auth.activation_state = "unbound"
            self.state.auth.cipher = None
            self.state.cipher = None
            await self._async_persist_auth_state()
            self.state.last_error = "device_unbound"
            self._session_complete = True
            return

        if message.kind == "low_power" and message.protocol_valid:
            self._set_runtime_state("ready", protocol_state="ready", connected=True)
            if self._active_import is None and self.state.import_state.startswith("complete:"):
                self.state.import_requested = None
            if self._disconnect_after_low_power:
                self._disconnect_after_low_power = False
                self._session_complete = True
            return

        if message.kind == "push_data" and message.glucose is not None:
            await self._handle_push(message.glucose, raw)

    async def _handle_push(self, glucose: DecodedGlucose, raw: bytes) -> None:
        sample_time = dt_util.utcnow()
        await self._publish_glucose_points(
            [glucose],
            timestamps={glucose.glucose_id: sample_time},
            source="live",
            timestamp_source="live_observed",
            raw_frame_hex=format_hex(raw),
        )
        await self._write_command(build_push_ack(), "push_ack")

        if self._active_import is not None:
            return

        if self._manual_import_request is not None:
            self._active_import = self._build_latest_sync_request(self._manual_import_request)
        else:
            self._active_import = self._select_automatic_import(include_latest=True)

        if self._active_import is None:
            self._session_complete = True
            return

        if self._manual_import_request is None:
            self.state.import_requested = "automatic_archive"
        self.state.import_state = self._import_state_value("queued", self._active_import)
        self.coordinator.async_touch()
        if (
            not self._set_date_confirmed
            and not (
                self._pending_response is not None
                and self._pending_response.expected_kind == "set_date"
            )
        ):
            await self._send_protocol_command(
                build_set_date_request(dt_util.now()),
                "set_date",
                expected_kind="set_date",
                protocol_state="waiting_set_date_from_push",
            )
            return
        await self._send_next_fast_pull()

    async def _handle_fast_pull(self, raw: bytes) -> None:
        active_import = self._active_import
        cipher = self.state.cipher
        if active_import is None or cipher is None:
            await self._send_protocol_command(
                build_check_device_reset_request(),
                "reset_check",
                expected_kind="reset_check",
                protocol_state="waiting_reset_check",
            )
            return

        try:
            records = list(decode_ct5_fast_pull_series(raw, cipher))
        except ValueError as exc:
            self.state.last_error = str(exc)
            self._needs_reconnect = True
            self._mark_import_retry(active_import)
            return

        usable_records = (
            records
            if active_import.end_id is None
            else [record for record in records if record.glucose_id <= active_import.end_id]
        )
        if usable_records:
            self._note_archive_floor_from_records(active_import, usable_records)
            timestamps = {
                record.glucose_id: self._timestamp_for_import(record.glucose_id)
                for record in usable_records
            }
            await self._publish_glucose_points(
                usable_records,
                timestamps=timestamps,
                source="import",
                timestamp_source="reconstructed_from_live_anchor",
                raw_frame_hex=format_hex(raw),
            )
            active_import.imported_records += len(usable_records)
            self.state.import_state = self._import_state_value(
                "importing",
                active_import,
                active_import.imported_records,
            )
            self.coordinator.async_touch()

        if (
            not records
            or not usable_records
            or (
                active_import.end_id is not None
                and usable_records[-1].glucose_id >= active_import.end_id
            )
        ):
            probe_result = None
            if active_import.phase == "archive_backfill" and not usable_records:
                probe_result = self._advance_archive_floor_probe_from_empty(active_import)

            if (
                active_import.phase in {"gap_fill", "archive_backfill"}
                and not usable_records
                and probe_result != "resolved_floor"
                and not self._is_import_range_satisfied(active_import)
            ):
                if probe_result == "retry_probe":
                    self._needs_reconnect = True
                    self._mark_import_retry(active_import)
                    return
                self._needs_reconnect = True
                self._mark_import_retry(active_import)
                return

            if not records or not usable_records:
                checkpoint = self.state.checkpoint
                if checkpoint is not None:
                    checkpoint.last_success_at = dt_util.utcnow()
                    await self._async_persist_checkpoint()

            follow_up_import: ImportRequest | None = None
            if active_import.phase == "latest_sync" and self._manual_import_request is not None:
                if self._manual_import_request.gap_only:
                    follow_up_import = self._build_requested_gap_fill_import(
                        self._manual_import_request
                    )
                else:
                    follow_up_import = self._build_requested_history_import(
                        self._manual_import_request
                    )
            elif active_import.phase == "latest_catchup":
                follow_up_import = self._build_automatic_follow_up_request()
            elif active_import.phase == "gap_fill":
                follow_up_import = self._build_automatic_follow_up_request()
            elif active_import.phase == "archive_backfill":
                follow_up_import = self._build_automatic_follow_up_request()

            if follow_up_import is not None:
                self._active_import = follow_up_import
                self.state.import_state = self._import_state_value(
                    "queued",
                    follow_up_import,
                )
                self.coordinator.async_touch()
                await self._send_next_fast_pull()
                return

            self._complete_import(active_import)
            self._disconnect_after_low_power = True
            await self._send_protocol_command(
                build_check_device_reset_request(),
                "reset_check",
                expected_kind="reset_check",
                protocol_state="waiting_reset_check",
            )
            return

        next_probe = self._next_archive_floor_probe_id()
        if active_import.phase == "archive_backfill" and next_probe is not None:
            active_import.start_id = next_probe
            active_import.next_id = next_probe
            self._needs_reconnect = True
            self._mark_import_retry(active_import)
            return

        active_import.next_id = usable_records[-1].glucose_id + 1
        await self._send_next_fast_pull()

    async def _send_next_fast_pull(self) -> None:
        active_import = self._active_import
        if active_import is None:
            return

        batch_limit = (
            LATEST_FAST_PULL_BATCH_LIMIT
            if active_import.phase in {"latest_sync", "latest_catchup"}
            else ARCHIVE_FAST_PULL_BATCH_LIMIT
        )
        if active_import.end_id is None:
            count = batch_limit
        else:
            remaining = active_import.end_id - active_import.next_id + 1
            count = min(batch_limit, max(1, remaining))
        import_label = self._import_request_label(active_import)
        self.state.protocol_state = f"importing:{import_label}"
        self.state.import_state = self._import_state_value(
            "importing",
            active_import,
            active_import.imported_records,
        )
        self.coordinator.async_touch()
        await self._send_protocol_command(
            build_fast_pull_request(active_import.next_id, count=count),
            f"fast_pull:{active_import.next_id}",
            expected_kind="fast_pull",
            protocol_state=f"importing:{import_label}",
        )

    async def _send_protocol_command(
        self,
        payload: bytes,
        label: str,
        *,
        expected_kind: str | None,
        protocol_state: str,
    ) -> None:
        self.state.protocol_state = protocol_state
        self.coordinator.async_touch()
        await self._write_command(payload, label)
        if expected_kind is None:
            self._pending_response = None
        else:
            self._pending_response = PendingResponse(
                label=label,
                expected_kind=expected_kind,
                payload=payload,
                protocol_state=protocol_state,
            )

    def _timestamp_for_import(self, glucose_id: int) -> datetime:
        latest_id = self.state.latest_glucose_id
        latest_sample_at = self.state.latest_sample_at
        if latest_id is None or latest_sample_at is None:
            return dt_util.utcnow()
        return latest_sample_at + timedelta(minutes=(glucose_id - latest_id) * 3)

    def _should_publish_historical_sample(
        self,
        existing: StoredSample | None,
        sample: StoredSample,
    ) -> bool:
        if existing is None:
            return True
        if existing.glucose_mg != sample.glucose_mg:
            return True
        if sample.timestamp_source == "live_observed" and (
            existing.timestamp_source != "live_observed"
            or existing.sample_timestamp != sample.sample_timestamp
        ):
            return True
        return False

    async def _publish_glucose_points(
        self,
        records: list[DecodedGlucose],
        *,
        timestamps: dict[int, datetime],
        source: str,
        timestamp_source: str,
        raw_frame_hex: str,
    ) -> None:
        if not records:
            return

        entity_id = self._resolve_glucose_entity_id()
        points: list[HistoricalStatePoint] = []
        history_records: list[DecodedGlucose] = []
        history_timestamps: dict[int, datetime] = {}
        stored_samples: list[StoredSample] = []
        received_at = dt_util.utcnow()
        existing_samples: dict[int, StoredSample | None] = {}

        for record in records:
            timestamp = timestamps[record.glucose_id]
            sample = StoredSample(
                glucose_id=record.glucose_id,
                sample_timestamp=timestamp,
                timestamp_source=timestamp_source,
                received_at=received_at,
                source=source,
                variant=record.variant,
                cipher=record.cipher,
                glucose_mg=record.glucose_mg,
                glucose_mmol=record.glucose_mmol,
                trend=record.trend,
                trend_code=record.trend_code,
                temperature_c=record.temperature_c,
                ib=record.ib,
                iw=record.iw,
                status_code=record.status_code,
                error_code=record.error_code,
                calibration_status=record.calibration_status,
                be_voltage_mv=record.be_voltage_mv,
                we_voltage_mv=record.we_voltage_mv,
                re_voltage_mv=record.re_voltage_mv,
                ce_voltage_mv=record.ce_voltage_mv,
                battery_mv=record.battery_mv,
                warn_code=None,
                glucose_status=None,
                bg_count=None,
                bgi_count=None,
                show_glucose=record.glucose_mmol,
                show_glucose_mg=record.glucose_mg,
                time_sample_number=None,
                algorithm=self.state.auth.firmware_algorithm_version,
                raw_frame_hex=raw_frame_hex,
            )
            stored_samples.append(sample)

            existing = existing_samples.get(record.glucose_id)
            if record.glucose_id not in existing_samples:
                existing = self.manager.storage.get_sample(self.state.address, record.glucose_id)
            if self._should_publish_historical_sample(existing, sample):
                points.append(
                    HistoricalStatePoint(
                        timestamp=timestamp,
                        state=str(record.glucose_mg),
                        attributes=self._glucose_attributes(record, source, timestamp_source),
                    )
                )
                history_records.append(record)
                history_timestamps[record.glucose_id] = timestamp
            existing_samples[record.glucose_id] = sample

        await self.manager.storage.async_record_samples(self.state.address, stored_samples)

        if entity_id is not None and points:
            await async_import_state_history(self.hass, entity_id, points)
            checkpoint = self.state.checkpoint
            if checkpoint is not None:
                latest_imported_id = max(record.glucose_id for record in history_records)
                current_synced = checkpoint.history_synced_through_id or 0
                if latest_imported_id > current_synced:
                    checkpoint.history_synced_through_id = latest_imported_id
                    self._checkpoint_dirty = True
        if history_records:
            await self._publish_projection_history(
                history_records,
                timestamps=history_timestamps,
                source=source,
                timestamp_source=timestamp_source,
            )

        latest = records[-1]
        imported_latest_id = latest.glucose_id
        latest_time = timestamps[latest.glucose_id]
        if self.state.latest_glucose_id is None or latest.glucose_id >= self.state.latest_glucose_id:
            self.state.latest_glucose_id = latest.glucose_id
            self.state.latest_glucose_mg = latest.glucose_mg
            self.state.latest_sample_at = latest_time
            self.state.latest_sample = stored_samples[-1]

        self.state.last_seen = received_at
        self.state.cipher = latest.cipher
        self.state.protocol_variant = latest.variant
        if self.state.auth.cipher != latest.cipher:
            self.state.auth.cipher = latest.cipher
            if self.state.auth.cipher_source is None:
                self.state.auth.cipher_source = "glucose_frame"
            await self._async_persist_auth_state()
        self._advance_checkpoint(records, timestamps=timestamps, source=source)
        self._refresh_archive_cursor()
        await self._async_persist_checkpoint()
        if (
            entity_id is not None
            and self.state.latest_sample is not None
            and self.state.latest_sample.glucose_id != imported_latest_id
        ):
            await self._async_restore_live_glucose_entity_state(entity_id)
        self.coordinator.async_touch()

    def _advance_checkpoint(
        self,
        records: list[DecodedGlucose],
        *,
        timestamps: dict[int, datetime],
        source: str,
    ) -> None:
        checkpoint = self.state.checkpoint
        if checkpoint is None or not records:
            return

        latest = records[-1]
        latest_time = timestamps[latest.glucose_id]
        if checkpoint.live_anchor_id is None or latest.glucose_id >= checkpoint.live_anchor_id:
            checkpoint.live_anchor_id = latest.glucose_id
            checkpoint.live_anchor_sample_at = latest_time

        if source == "live":
            confirmed = checkpoint.confirmed_glucose_id
            if confirmed is None or latest.glucose_id <= confirmed + 1:
                checkpoint.confirmed_glucose_id = latest.glucose_id
                if (
                    checkpoint.backfill_target_id is not None
                    and checkpoint.confirmed_glucose_id >= checkpoint.backfill_target_id
                ):
                    checkpoint.backfill_target_id = None
                    checkpoint.next_missing_glucose_id = None
            elif latest.glucose_id > confirmed + 1:
                checkpoint.backfill_target_id = max(
                    checkpoint.backfill_target_id or latest.glucose_id,
                    latest.glucose_id,
                )
                checkpoint.next_missing_glucose_id = confirmed + 1
            checkpoint.last_success_at = dt_util.utcnow()
            return

        if checkpoint.confirmed_glucose_id is None:
            checkpoint.last_success_at = dt_util.utcnow()
            return

        expected = checkpoint.next_missing_glucose_id or (checkpoint.confirmed_glucose_id + 1)
        for record in sorted(records, key=lambda item: item.glucose_id):
            if record.glucose_id < expected:
                continue
            if record.glucose_id == expected:
                checkpoint.confirmed_glucose_id = record.glucose_id
                expected += 1
                continue
            break

        if (
            checkpoint.backfill_target_id is not None
            and checkpoint.confirmed_glucose_id is not None
            and checkpoint.confirmed_glucose_id >= checkpoint.backfill_target_id
        ):
            checkpoint.backfill_target_id = None
            checkpoint.next_missing_glucose_id = None
        elif checkpoint.backfill_target_id is not None:
            checkpoint.next_missing_glucose_id = expected
        checkpoint.last_success_at = dt_util.utcnow()

    async def _async_persist_checkpoint(self) -> None:
        checkpoint = self.state.checkpoint
        if checkpoint is None:
            return
        checkpoint.live_anchor_id = self.state.latest_glucose_id or checkpoint.live_anchor_id
        checkpoint.live_anchor_sample_at = self.state.latest_sample_at or checkpoint.live_anchor_sample_at
        checkpoint.last_connectable_advertisement_at = self.state.last_connectable_advertisement_at
        self._refresh_archive_cursor()
        await self.manager.storage.async_set_checkpoint(self.state.address, checkpoint)
        self._checkpoint_dirty = False

    def _resolve_glucose_entity_id(self) -> str | None:
        return self._resolve_entity_id("glucose_mg")

    def _resolve_entity_id(self, key: str) -> str | None:
        if key in self._entity_id_cache:
            return self._entity_id_cache[key]
        registry = er.async_get(self.hass)
        unique_id = f"{DOMAIN}_{self.state.address.replace(':', '').lower()}_{key}"
        entity_id = registry.async_get_entity_id("sensor", DOMAIN, unique_id)
        self._entity_id_cache[key] = entity_id
        return entity_id

    async def _publish_projection_history(
        self,
        records: list[DecodedGlucose],
        *,
        timestamps: dict[int, datetime],
        source: str,
        timestamp_source: str,
    ) -> None:
        projections: tuple[
            tuple[str, Callable[[DecodedGlucose], object | None], dict[str, object]],
            ...,
        ] = (
            (
                "glucose_mmol",
                lambda record: round(record.glucose_mmol, 1),
                {
                    "friendly_name": f"{self.state.name} Glucose mmol/L",
                    "unit_of_measurement": "mmol/L",
                    "state_class": "measurement",
                },
            ),
            (
                "trend",
                lambda record: record.trend,
                {"friendly_name": f"{self.state.name} Trend"},
            ),
            (
                "trend_code",
                lambda record: record.trend_code,
                {"friendly_name": f"{self.state.name} Trend Code"},
            ),
            (
                "temperature_c",
                lambda record: round(record.temperature_c, 2),
                {
                    "friendly_name": f"{self.state.name} Temperature",
                    "unit_of_measurement": "°C",
                    "state_class": "measurement",
                },
            ),
            (
                "ib",
                lambda record: round(record.ib, 2),
                {"friendly_name": f"{self.state.name} IB"},
            ),
            (
                "iw",
                lambda record: round(record.iw, 2),
                {"friendly_name": f"{self.state.name} IW"},
            ),
            (
                "status_code",
                lambda record: record.status_code,
                {"friendly_name": f"{self.state.name} Status Code"},
            ),
            (
                "error_code",
                lambda record: record.error_code,
                {"friendly_name": f"{self.state.name} Error Code"},
            ),
            (
                "calibration_status",
                lambda record: record.calibration_status,
                {"friendly_name": f"{self.state.name} Calibration Status"},
            ),
            (
                "battery_mv",
                lambda record: record.battery_mv,
                {
                    "friendly_name": f"{self.state.name} Battery",
                    "unit_of_measurement": "mV",
                    "state_class": "measurement",
                },
            ),
            (
                "be_voltage_mv",
                lambda record: record.be_voltage_mv,
                {
                    "friendly_name": f"{self.state.name} BE Voltage",
                    "unit_of_measurement": "mV",
                    "state_class": "measurement",
                },
            ),
            (
                "we_voltage_mv",
                lambda record: record.we_voltage_mv,
                {
                    "friendly_name": f"{self.state.name} WE Voltage",
                    "unit_of_measurement": "mV",
                    "state_class": "measurement",
                },
            ),
            (
                "re_voltage_mv",
                lambda record: record.re_voltage_mv,
                {
                    "friendly_name": f"{self.state.name} RE Voltage",
                    "unit_of_measurement": "mV",
                    "state_class": "measurement",
                },
            ),
            (
                "ce_voltage_mv",
                lambda record: record.ce_voltage_mv,
                {
                    "friendly_name": f"{self.state.name} CE Voltage",
                    "unit_of_measurement": "mV",
                    "state_class": "measurement",
                },
            ),
            (
                "protocol_variant",
                lambda record: record.variant,
                {"friendly_name": f"{self.state.name} Protocol Variant"},
            ),
        )

        for key, value_fn, base_attrs in projections:
            entity_id = self._resolve_entity_id(key)
            if entity_id is None:
                continue
            points: list[HistoricalStatePoint] = []
            for record in records:
                value = value_fn(record)
                if value is None:
                    continue
                attrs = dict(base_attrs)
                attrs["source"] = source
                attrs["timestamp_source"] = timestamp_source
                attrs["glucose_id"] = record.glucose_id
                points.append(
                    HistoricalStatePoint(
                        timestamp=timestamps[record.glucose_id],
                        state=str(value),
                        attributes=attrs,
                    )
                )
            if points:
                await async_import_state_history(self.hass, entity_id, points)

    def _glucose_attributes(
        self,
        record: DecodedGlucose,
        source: str,
        timestamp_source: str,
    ) -> dict[str, object]:
        attrs: dict[str, object] = {
            "friendly_name": f"{self.state.name} Glucose",
            "unit_of_measurement": "mg/dL",
            "state_class": "measurement",
            "glucose_id": record.glucose_id,
            "glucose_mmol": record.glucose_mmol,
            "trend": record.trend,
            "trend_code": record.trend_code,
            "temperature_c": record.temperature_c,
            "ib": record.ib,
            "iw": record.iw,
            "status_code": record.status_code,
            "error_code": record.error_code,
            "calibration_status": record.calibration_status,
            "variant": record.variant,
            "cipher": record.cipher,
            "warn_code": None,
            "glucose_status": None,
            "bg_count": None,
            "bgi_count": None,
            "show_glucose": record.glucose_mmol,
            "show_glucose_mg": record.glucose_mg,
            "time_sample_number": None,
            "algorithm": self.state.auth.firmware_algorithm_version,
            "timestamp_source": timestamp_source,
            "source": source,
            "runtime_state": self.state.runtime_state,
            "confirmed_glucose_id": self.state.confirmed_glucose_id,
            "backfill_target_id": self.state.backfill_target_id,
            "next_missing_glucose_id": self.state.next_missing_glucose_id,
        }
        if record.be_voltage_mv is not None:
            attrs["be_voltage_mv"] = record.be_voltage_mv
        if record.we_voltage_mv is not None:
            attrs["we_voltage_mv"] = record.we_voltage_mv
        if record.re_voltage_mv is not None:
            attrs["re_voltage_mv"] = record.re_voltage_mv
        if record.ce_voltage_mv is not None:
            attrs["ce_voltage_mv"] = record.ce_voltage_mv
        if record.battery_mv is not None:
            attrs["battery_mv"] = record.battery_mv
        return attrs

    async def _write_command(self, payload: bytes, label: str) -> None:
        client = self._client
        if client is None:
            return
        async with self._write_lock:
            _LOGGER.debug("write %s %s", label, format_hex(payload))
            await self.manager.storage.async_record_raw_frame(
                self.state.address,
                direction="tx",
                kind=label,
                frame_hex=format_hex(payload),
                glucose_ids=[],
            )
            await client.write_gatt_char(
                WRITE_CHARACTERISTIC_UUID,
                payload,
                response=False,
            )
