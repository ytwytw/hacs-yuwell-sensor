from __future__ import annotations

from dataclasses import dataclass
import logging

from bleak.backends.device import BLEDevice
from bleak.exc import BleakError
from bleak_retry_connector import (
    BleakClientWithServiceCache,
    close_stale_connections_by_address,
    establish_connection,
)

from homeassistant.components import bluetooth
from homeassistant.components.bluetooth import BluetoothServiceInfoBleak
from homeassistant.const import CONF_ADDRESS
from homeassistant.core import HomeAssistant

from .const import (
    LOCAL_NAME_PREFIX,
    NOTIFY_CHARACTERISTIC_UUID,
    SERVICE_UUID,
    WRITE_CHARACTERISTIC_UUID,
)

_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class YuwellProbeResult:
    address: str
    name: str


def looks_like_anytime_name(name: str | None) -> bool:
    """Quick local-name filter for candidate devices."""
    return bool(name and name.strip().lower().startswith(LOCAL_NAME_PREFIX.lower()))


def _has_expected_gatt_shape(services) -> bool:
    service = next((svc for svc in services if svc.uuid.lower() == SERVICE_UUID), None)
    if service is None:
        return False

    has_notify = False
    has_write = False
    for characteristic in service.characteristics:
        uuid = characteristic.uuid.lower()
        properties = {prop.lower() for prop in characteristic.properties}
        if uuid == NOTIFY_CHARACTERISTIC_UUID and "notify" in properties:
            has_notify = True
        if uuid == WRITE_CHARACTERISTIC_UUID and (
            "write-without-response" in properties or "write" in properties
        ):
            has_write = True

    return has_notify and has_write


async def async_get_ble_device(
    hass: HomeAssistant,
    address: str,
    discovery_info: BluetoothServiceInfoBleak | None = None,
    *,
    allow_last_service_info: bool = True,
    prefer_discovery_only: bool = False,
) -> BLEDevice | None:
    """Resolve the current BLEDevice instance through HA's Bluetooth layer."""
    if prefer_discovery_only:
        return None if discovery_info is None else discovery_info.device

    if ble_device := bluetooth.async_ble_device_from_address(hass, address, True):
        return ble_device

    if discovery_info is not None:
        return discovery_info.device

    if not allow_last_service_info:
        return None

    if last_service_info := bluetooth.async_last_service_info(hass, address, True):
        return last_service_info.device

    if last_service_info := bluetooth.async_last_service_info(hass, address, False):
        return last_service_info.device

    return None


async def async_probe_candidate(
    hass: HomeAssistant,
    discovery_info: BluetoothServiceInfoBleak,
) -> YuwellProbeResult | None:
    """Actively connect and verify the CT5 GATT service/characteristic layout."""
    address = discovery_info.address
    ble_device = await async_get_ble_device(hass, address, discovery_info)
    if ble_device is None:
        return None

    await close_stale_connections_by_address(address)
    client = None
    try:
        client = await establish_connection(
            BleakClientWithServiceCache,
            ble_device,
            discovery_info.name or address,
            use_services_cache=False,
        )
        services = client.services
        if services is None:
            services = await client.get_services()
        if not _has_expected_gatt_shape(services):
            _LOGGER.debug("Candidate %s failed CT5 GATT shape validation", address)
            return None
        return YuwellProbeResult(
            address=address,
            name=discovery_info.name or address,
        )
    except BleakError as exc:
        _LOGGER.debug("Failed probing %s: %s", address, exc, exc_info=True)
        return None
    finally:
        if client is not None and client.is_connected:
            await client.disconnect()
