from __future__ import annotations

import logging

from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

from .const import DOMAIN
from .models import YuwellDeviceState

_LOGGER = logging.getLogger(__name__)


class YuwellCoordinator(DataUpdateCoordinator[None]):
    """Small state-only coordinator for the evolving Yuwell runtime."""

    def __init__(self, hass, state: YuwellDeviceState) -> None:
        super().__init__(hass, _LOGGER, name=f"{DOMAIN}-{state.address}")
        self.state = state

    def async_touch(self) -> None:
        """Notify listeners that in-memory device state changed."""
        self.async_set_updated_data(None)
