"""Home Assistant storage and lifecycle for the optional counter guard."""

from __future__ import annotations

import logging
from dataclasses import asdict
from pathlib import Path
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store
from homeassistant.util.file import WriteError

from .const import (
    CONF_COUNTER_GUARD,
    CONF_COUNTER_GUARD_GENERATION,
    CONF_COUNTER_GUARD_MAX_GAP,
    CONF_COUNTER_GUARD_MAX_POWER,
    DEFAULT_COUNTER_GUARD_MAX_GAP,
    DEFAULT_COUNTER_GUARD_MAX_POWER,
    DOMAIN,
)
from .counter_guard import CounterGuard, parse_reading

_LOGGER = logging.getLogger(__name__)


class GuardStorage:
    """Persist accepted anchors per config entry and canonical OBIS key."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        self._hass = hass
        self._store = Store(
            hass, 1, f"{DOMAIN}.counter_guard.{entry.entry_id}", atomic_writes=True
        )
        self._generation = entry.options.get(CONF_COUNTER_GUARD_GENERATION, "")
        self._max_power = float(
            entry.options.get(
                CONF_COUNTER_GUARD_MAX_POWER, DEFAULT_COUNTER_GUARD_MAX_POWER
            )
        )
        self._max_gap = float(
            entry.options.get(CONF_COUNTER_GUARD_MAX_GAP, DEFAULT_COUNTER_GUARD_MAX_GAP)
        )
        self._guards: dict[str, CounterGuard] = {}
        self._anchors: dict[str, Any] = {}
        self._blocked = False
        self._last_warning: dict[str, float] = {}

    async def async_load(self) -> None:
        """Load anchors and fail closed if an existing record cannot be validated."""
        try:
            existed = await self._hass.async_add_executor_job(
                Path(self._store.path).exists
            )
            data = await self._store.async_load()
            if data is None:
                if existed:
                    raise ValueError("existing storage could not be read")
                return
            if not isinstance(data, dict) or not isinstance(data.get("anchors"), dict):
                raise TypeError("invalid storage format")
            if data.get("generation", "") != self._generation:
                # The options flow requested a one-time rebaseline. Persist that
                # decision immediately so subsequent restarts do not repeat it.
                await self._store.async_save(
                    {"generation": self._generation, "anchors": {}}
                )
                return
            for key, raw in data["anchors"].items():
                reading = parse_reading(raw["value"], float(raw["time"]))
                self._guards[key] = CounterGuard(
                    self._max_power, self._max_gap, reading
                )
                self._anchors[key] = asdict(reading)
        except (
            HomeAssistantError,
            WriteError,
            OSError,
            ValueError,
            TypeError,
            KeyError,
            OverflowError,
        ) as err:
            self._blocked = True
            _LOGGER.error(
                "Energy counter guard blocked: cannot load saved anchors: %s", err
            )

    async def async_value(self, key: str, raw: Any, now: float) -> float | None:
        """Filter a reading, durably save changed anchors before returning a value."""
        if self._blocked:
            return None
        guard = self._guards.get(key)
        if guard is None:
            guard = self._guards[key] = CounterGuard(self._max_power, self._max_gap)
        confirmed, reason = guard.propose(raw, now)
        if reason is not None:
            self._warn(key, now, reason)
        if confirmed is None:
            return None

        needs_save = guard.needs_save(confirmed)
        if needs_save:
            anchors = {**self._anchors, key: asdict(confirmed)}
            try:
                await self._store.async_save(
                    {"generation": self._generation, "anchors": anchors}
                )
            except (HomeAssistantError, WriteError, OSError) as err:
                self._warn(key, now, f"unable to persist confirmed counter: {err}")
                guard.candidate = None
                return None
            self._anchors = anchors
        guard.commit(confirmed, saved=needs_save)
        return confirmed.value

    def _warn(self, key: str, now: float, reason: str) -> None:
        """Rate-limit warnings for a continuously malformed meter stream."""
        if now - self._last_warning.get(key, float("-inf")) >= 60:
            _LOGGER.warning("Energy counter guard rejected %s: %s", key, reason)
            self._last_warning[key] = now


async def async_create_guard(
    hass: HomeAssistant, entry: ConfigEntry
) -> GuardStorage | None:
    """An opt-in guard preserves existing installations' behavior."""
    if not entry.options.get(CONF_COUNTER_GUARD, False):
        return None
    guard = GuardStorage(hass, entry)
    await guard.async_load()
    return guard
