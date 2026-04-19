from __future__ import annotations

from dataclasses import dataclass

from homeassistant.components.button import ButtonEntity, ButtonEntityDescription
from homeassistant.helpers.device_registry import CONNECTION_BLUETOOTH, DeviceInfo
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from .const import DOMAIN, MANUFACTURER, MODEL
from .models import YuwellConfigEntry


@dataclass(frozen=True, kw_only=True)
class YuwellButtonDescription(ButtonEntityDescription):
    retry_activation: bool = False
    retire_sensor: bool = False
    resume_sensor: bool = False


BUTTON_DESCRIPTIONS: tuple[YuwellButtonDescription, ...] = (
    YuwellButtonDescription(
        key="retry_activation",
        name="Retry Activation",
        icon="mdi:play-circle-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        retry_activation=True,
    ),
    YuwellButtonDescription(
        key="retire_sensor",
        name="Retire Sensor",
        icon="mdi:archive-lock-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        retire_sensor=True,
    ),
    YuwellButtonDescription(
        key="resume_sensor",
        name="Resume Sensor",
        icon="mdi:archive-refresh-outline",
        entity_category=EntityCategory.DIAGNOSTIC,
        resume_sensor=True,
    ),
)


async def async_setup_entry(
    hass,
    entry: YuwellConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up Yuwell Anytime buttons."""
    async_add_entities(
        YuwellImportButton(entry, description) for description in BUTTON_DESCRIPTIONS
    )


class YuwellImportButton(ButtonEntity):
    """Per-device Yuwell action button."""

    entity_description: YuwellButtonDescription
    _attr_has_entity_name = True
    _attr_should_poll = False

    def __init__(self, entry: YuwellConfigEntry, description: YuwellButtonDescription) -> None:
        self.entity_description = description
        self._runtime = entry.runtime_data.runtime
        self._state = entry.runtime_data.state
        self._attr_unique_id = (
            f"{DOMAIN}_{self._state.address.replace(':', '').lower()}_{description.key}"
        )

    @property
    def device_info(self) -> DeviceInfo:
        """Describe the parent Yuwell device."""
        return DeviceInfo(
            connections={(CONNECTION_BLUETOOTH, self._state.address)},
            manufacturer=MANUFACTURER,
            model=MODEL,
            name=self._state.name,
        )

    async def async_press(self) -> None:
        """Trigger the requested action."""
        if self.entity_description.retry_activation:
            await self._runtime.async_retry_activation()
        elif self.entity_description.retire_sensor:
            await self._runtime.async_set_retired(True)
        elif self.entity_description.resume_sensor:
            await self._runtime.async_set_retired(False)
