"""Regression tests using synthetic counter values, no personal device data."""

import math

import pytest

from custom_components.gplug_energy.counter_guard import (
    CounterGuard,
    Reading,
    parse_reading,
)


@pytest.mark.parametrize(
    "raw",
    [
        0,
        7,
        70,
        123,
        1234,
        1234.56,
        1200,
        -1,
        True,
        None,
        "n/a",
        math.nan,
        math.inf,
        100000,
    ],
)
def test_rejects_bad_readings(raw):
    """Zeros, truncated digits, negative, nonnumeric and large forward jumps."""
    guard = CounterGuard(30, 20, Reading(1234.567, 1000))
    value, reason = guard.propose(raw, 1010)
    assert value is None
    assert reason is not None
    assert guard.anchor == Reading(1234.567, 1000)


def test_confirm_before_publish_and_restore():
    """The latest candidate is never published before another plausible reading."""
    guard = CounterGuard(30, 20, Reading(1234.567, 1000))
    assert guard.propose(1234.568, 1010) == (None, None)
    confirmed, reason = guard.propose(1234.569, 1020)
    assert confirmed == Reading(1234.568, 1010)
    assert reason is None
    assert guard.needs_save(confirmed)
    guard.commit(confirmed, saved=True)
    assert guard.anchor == confirmed
    assert guard.saved == confirmed
    restored = CounterGuard(30, 20, guard.saved)
    assert restored.propose(0, 1030)[1]
    assert restored.propose(1234.57, 1040) == (None, None)
    assert restored.propose(1234.571, 1050)[0] == Reading(1234.57, 1040)


def test_false_small_spike_and_duplicate():
    """Even an isolated plausible increase or immediate duplicate is not released."""
    guard = CounterGuard(30, 20, Reading(100, 1000))
    assert guard.propose(100.04, 1010) == (None, None)
    assert guard.propose(100.04, 1010.1) == (None, None)
    assert guard.propose(100.001, 1020)[1]
    assert guard.propose(100.002, 1030)[0] == Reading(100.001, 1020)


def test_initialization_zero_and_time_window():
    """An inactive tariff may legitimately start at zero."""
    guard = CounterGuard(30, 20)
    assert guard.propose(0, 1000) == (None, None)
    assert guard.propose(0, 5000) == (None, None)
    confirmed, _ = guard.propose("0.0", 5010)
    assert confirmed == Reading(0, 5000)
    guard.commit(confirmed, saved=True)
    assert not guard.needs_save(Reading(0, 5010))
    guard.commit(Reading(0, 5010), saved=False)
    assert guard.saved.time == 5000
    assert guard.needs_save(Reading(0, 5301))
    assert guard.propose(0, 4999)[1]
    assert guard.propose(25, 100000)[1]


@pytest.mark.parametrize("value, now", [(1, math.nan), (1, 0), (1, math.inf)])
def test_invalid_clock(value, now):
    with pytest.raises(ValueError):
        parse_reading(value, now)
