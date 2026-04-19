from __future__ import annotations

import re
from typing import Any

import voluptuous as vol

from homeassistant.components.bluetooth import (
    BluetoothServiceInfoBleak,
    async_discovered_service_info,
)
from homeassistant.config_entries import ConfigFlow, ConfigFlowResult
from homeassistant.const import CONF_ADDRESS, CONF_NAME

from .const import (
    CONF_ACTIVATION_MODE,
    CONF_AUTH_K,
    CONF_AUTH_R,
    CONF_DEVICE_COMMUNICATE_ID,
    CONF_EXPIRY_DATE,
    CONF_LOT,
    CONF_PROBE_VERIFIED,
    CONF_PRODUCTION_DATE,
    CONF_RAW_UDI,
    CONF_SENSOR_CODE,
    DOMAIN,
)
from .probe import YuwellProbeResult, async_probe_candidate, looks_like_anytime_name

_CT5_SENSOR_CODE_PATTERN = re.compile(r"^[1-9A-Z][1-9][0-9](0[1-9]|[1-4][0-9]|5[0-3])[1-9][0-9]{6}$")
_CT5_SENSOR_CODE_PREFIXES = {
    "A4",
    "A5",
    "B2",
    "B3",
    "B4",
    "C2",
    "C4",
    "D4",
    "D5",
    "E3",
    "E4",
    "F4",
    "G4",
    "N3",
    "P3",
    "P4",
}


def _normalize_optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _normalize_sensor_code(value: Any) -> str | None:
    text = _normalize_optional_text(value)
    if text is None:
        return None
    return text.upper()


def _looks_like_ct5_sensor_code(sensor_code: str) -> bool:
    return bool(
        _CT5_SENSOR_CODE_PATTERN.match(sensor_code)
        and sensor_code[:2] in _CT5_SENSOR_CODE_PREFIXES
    )


def _normalize_address(value: Any) -> str | None:
    text = _normalize_optional_text(value)
    if text is None:
        return None
    return text.upper()


class YuwellAnytimeConfigFlow(ConfigFlow, domain=DOMAIN):
    """Handle config flow for Yuwell Anytime sensors."""

    VERSION = 1

    def __init__(self) -> None:
        """Initialize the flow."""
        self._discovery_info: BluetoothServiceInfoBleak | None = None
        self._discovered_devices: dict[str, BluetoothServiceInfoBleak] = {}
        self._selected_discovery_info: BluetoothServiceInfoBleak | None = None

    def _async_create_candidate_entry(
        self,
        discovery_info: BluetoothServiceInfoBleak,
        probe_result: YuwellProbeResult | None,
        activation_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Create an entry, falling back to name-only onboarding for sleepy sensors."""
        if probe_result is None:
            name = discovery_info.name or discovery_info.address
            title = name
            data: dict[str, Any] = {
                CONF_ADDRESS: discovery_info.address,
                CONF_NAME: name,
                CONF_PROBE_VERIFIED: False,
            }
        else:
            title = probe_result.name
            data = {
                CONF_ADDRESS: probe_result.address,
                CONF_NAME: probe_result.name,
                CONF_PROBE_VERIFIED: True,
            }

        if activation_input is not None:
            sensor_code = _normalize_sensor_code(activation_input.get(CONF_SENSOR_CODE))
            data[CONF_ACTIVATION_MODE] = (
                "manual_package_seeded" if sensor_code else "already_activated"
            )
            if sensor_code is not None:
                data[CONF_SENSOR_CODE] = sensor_code
            for key in (
                CONF_RAW_UDI,
                CONF_LOT,
                CONF_PRODUCTION_DATE,
                CONF_EXPIRY_DATE,
                CONF_DEVICE_COMMUNICATE_ID,
            ):
                if normalized := _normalize_optional_text(activation_input.get(key)):
                    data[key] = normalized
            if activation_input.get(CONF_AUTH_K) is not None:
                data[CONF_AUTH_K] = float(activation_input[CONF_AUTH_K])
            if activation_input.get(CONF_AUTH_R) is not None:
                data[CONF_AUTH_R] = float(activation_input[CONF_AUTH_R])

        if self._find_existing_entry_by_address(data[CONF_ADDRESS]) is not None:
            return self.async_abort(reason="already_configured")
        return self.async_create_entry(title=title, data=data)

    def _find_existing_entry_by_address(self, address: Any):
        normalized_address = _normalize_address(address)
        if normalized_address is None:
            return None
        for entry in self.hass.config_entries.async_entries(DOMAIN):
            if _normalize_address(entry.data.get(CONF_ADDRESS)) == normalized_address:
                return entry
        return None

    async def _async_validate_selected_device(
        self,
        discovery_info: BluetoothServiceInfoBleak,
        activation_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        probe_result = await async_probe_candidate(self.hass, discovery_info)
        return self._async_create_candidate_entry(discovery_info, probe_result, activation_input)

    async def async_step_bluetooth(
        self, discovery_info: BluetoothServiceInfoBleak
    ) -> ConfigFlowResult:
        """Handle a Bluetooth discovery."""
        if not looks_like_anytime_name(discovery_info.name):
            return self.async_abort(reason="not_supported")
        if self._find_existing_entry_by_address(discovery_info.address) is not None:
            return self.async_abort(reason="already_configured")

        await self.async_set_unique_id(discovery_info.address)
        self._abort_if_unique_id_configured()
        # Auto-add discovered Anytime sensors and let runtime validation happen later.
        return self._async_create_candidate_entry(discovery_info, None)

    async def async_step_bluetooth_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Confirm a discovered Bluetooth device."""
        assert self._discovery_info is not None
        if user_input is not None:
            return await self._async_validate_selected_device(self._discovery_info)

        self._set_confirm_only()
        return self.async_show_form(
            step_id="bluetooth_confirm",
            description_placeholders=self.context["title_placeholders"],
        )

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Handle manual setup from already discovered devices."""
        if user_input is not None:
            address = user_input[CONF_ADDRESS]
            if self._find_existing_entry_by_address(address) is not None:
                return self.async_abort(reason="already_configured")
            self._selected_discovery_info = self._discovered_devices[address]
            return await self.async_step_activation()

        current_addresses = self._async_current_ids(include_ignore=False)
        for discovery_info in async_discovered_service_info(self.hass):
            address = discovery_info.address
            if address in current_addresses or address in self._discovered_devices:
                continue
            if self._find_existing_entry_by_address(address) is not None:
                continue
            if not looks_like_anytime_name(discovery_info.name):
                continue
            self._discovered_devices[address] = discovery_info

        if not self._discovered_devices:
            return self.async_abort(reason="no_devices_found")

        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_ADDRESS): vol.In(
                        {
                            address: f"{info.name or address} ({address})"
                            for address, info in self._discovered_devices.items()
                        }
                    )
                }
            ),
        )

    async def async_step_activation(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Collect optional package-seeded activation inputs for brand-new sensors."""
        assert self._selected_discovery_info is not None
        errors: dict[str, str] = {}

        if user_input is not None:
            sensor_code = _normalize_sensor_code(user_input.get(CONF_SENSOR_CODE))
            device_communicate_id = _normalize_optional_text(
                user_input.get(CONF_DEVICE_COMMUNICATE_ID)
            )

            if sensor_code is not None and not _looks_like_ct5_sensor_code(sensor_code):
                errors["base"] = "invalid_sensor_code"
            elif device_communicate_id is not None and (
                len(device_communicate_id) < 12 or not device_communicate_id[:12].isdigit()
            ):
                errors["base"] = "invalid_device_communicate_id"
            elif (user_input.get(CONF_AUTH_K) is None) != (
                user_input.get(CONF_AUTH_R) is None
            ):
                errors["base"] = "activation_parameters_incomplete"
            else:
                user_input[CONF_SENSOR_CODE] = sensor_code
                if (
                    self._find_existing_entry_by_address(self._selected_discovery_info.address)
                    is not None
                ):
                    return self.async_abort(reason="already_configured")
                await self.async_set_unique_id(
                    self._selected_discovery_info.address,
                    raise_on_progress=False,
                )
                self._abort_if_unique_id_configured()
                return await self._async_validate_selected_device(
                    self._selected_discovery_info,
                    user_input,
                )

        return self.async_show_form(
            step_id="activation",
            data_schema=vol.Schema(
                {
                    vol.Optional(CONF_SENSOR_CODE): str,
                    vol.Optional(CONF_RAW_UDI): str,
                    vol.Optional(CONF_LOT): str,
                    vol.Optional(CONF_PRODUCTION_DATE): str,
                    vol.Optional(CONF_EXPIRY_DATE): str,
                    vol.Optional(CONF_DEVICE_COMMUNICATE_ID): str,
                    vol.Optional(CONF_AUTH_K): vol.All(vol.Coerce(float), vol.Range(min=0)),
                    vol.Optional(CONF_AUTH_R): vol.All(vol.Coerce(float), vol.Range(min=0)),
                }
            ),
            errors=errors,
        )
