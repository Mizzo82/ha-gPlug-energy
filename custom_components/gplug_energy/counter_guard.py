"""Opt-in plausibility checks for lifetime energy counters (kWh)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

# A small allowance for rounding and the sampling delay of the meter.
MARGIN_KWH = 0.02
CONFIRMATION_WINDOW = 3600.0
MIN_CONFIRMATION_INTERVAL = 1.0
SAVE_INTERVAL = 300.0


@dataclass(frozen=True)
class Reading:
    """A counter reading and its receipt time in seconds since the epoch."""

    value: float
    time: float


def parse_reading(value: Any, now: float) -> Reading:
    """Reject placeholders, booleans, negative and non-finite values."""
    if isinstance(value, bool):
        raise TypeError("boolean is not an energy reading")
    number = float(value)
    if not math.isfinite(number) or number < 0 or not math.isfinite(now) or now <= 0:
        raise ValueError("invalid energy reading or receipt time")
    return Reading(round(number, 4), now)


class CounterGuard:
    """Confirm each candidate with another plausible reading before releasing it."""

    def __init__(
        self,
        max_power_kw: float,
        max_gap_kwh: float,
        anchor: Reading | None = None,
    ) -> None:
        """Initialize from a previously persisted anchor, if available."""
        self.max_power_kw = max_power_kw
        self.max_gap_kwh = max_gap_kwh
        self.anchor = anchor
        self.candidate: Reading | None = None
        self.saved = anchor

    def _plausible(self, previous: Reading, current: Reading) -> bool:
        elapsed = current.time - previous.time
        maximum = min(self.max_gap_kwh, MARGIN_KWH + self.max_power_kw * elapsed / 3600)
        return (
            elapsed >= 0
            and current.value >= previous.value
            and current.value - previous.value <= maximum + 1e-8
        )

    def propose(self, raw: Any, now: float) -> tuple[Reading | None, str | None]:
        """Return the confirmed *previous* sample; do not advance the anchor yet."""
        try:
            reading = parse_reading(raw, now)
        except (ValueError, TypeError, OverflowError):
            self.candidate = None
            return None, "invalid counter reading"

        if self.anchor is not None and not self._plausible(self.anchor, reading):
            self.candidate = None
            return (
                None,
                "counter decreased, clock moved backwards or jump exceeded limit",
            )

        previous = self.candidate
        if (
            previous is not None
            and reading.time - previous.time < MIN_CONFIRMATION_INTERVAL
        ):
            return None, None
        self.candidate = reading
        if previous is None or reading.time - previous.time > CONFIRMATION_WINDOW:
            return None, None
        if not self._plausible(previous, reading):
            return None, "previous candidate was not confirmed"
        return previous, None

    def needs_save(self, reading: Reading) -> bool:
        """Persist every accepted change and periodically refresh unchanged anchors."""
        return (
            self.saved is None
            or self.saved.value != reading.value
            or reading.time - self.saved.time >= SAVE_INTERVAL
        )

    def commit(self, reading: Reading, *, saved: bool) -> None:
        """Advance the anchor after the caller successfully persists it, if needed."""
        self.anchor = reading
        if saved:
            self.saved = reading
