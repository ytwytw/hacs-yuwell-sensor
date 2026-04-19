from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util


@dataclass(frozen=True, slots=True)
class HistoricalStatePoint:
    timestamp: datetime
    state: str
    attributes: dict[str, Any]


async def async_import_state_history(
    hass: HomeAssistant,
    entity_id: str,
    points: list[HistoricalStatePoint],
) -> int:
    """Backfill a sequence of historical points into the HA state machine.

    The public state machine API accepts a timestamp float; recorder/history should
    persist those timestamps as if the events were emitted at the original time.
    """

    imported = 0
    for point in sorted(points, key=lambda item: item.timestamp):
        timestamp = dt_util.as_utc(point.timestamp).timestamp()
        hass.states.async_set(
            entity_id,
            point.state,
            point.attributes,
            force_update=True,
            timestamp=timestamp,
        )
        imported += 1

    # Yield back to the loop so recorder sees the queued state-changed events.
    await hass.async_block_till_done()
    return imported
