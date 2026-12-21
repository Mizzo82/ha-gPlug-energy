"""Persistence tests for opt-in guard, including failed storage and manual reset."""

from dataclasses import asdict
from unittest.mock import AsyncMock, patch

from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.gplug_energy.const import (
    CONF_COUNTER_GUARD,
    CONF_COUNTER_GUARD_GENERATION,
    DOMAIN,
)
from custom_components.gplug_energy.counter_guard import Reading
from custom_components.gplug_energy.guard_storage import (
    GuardStorage,
    async_create_guard,
)


def entry(**options):
    return MockConfigEntry(domain=DOMAIN, options=options)


async def test_guard_disabled(hass: HomeAssistant):
    assert await async_create_guard(hass, entry()) is None


async def test_storage_roundtrip_and_reset(hass: HomeAssistant, hass_storage):
    """Restore without publishing a stale anchor; a new reset token clears it once."""
    config = entry(counter_guard=True)
    guard = await async_create_guard(hass, config)
    assert await guard.async_value("Ei1_1.8.1", 100.123, 1000) is None
    assert await guard.async_value("Ei1_1.8.1", 100.124, 1010) == 100.123
    restored = await async_create_guard(hass, config)
    assert await restored.async_value("Ei1_1.8.1", 0, 1020) is None
    assert await restored.async_value("Ei1_1.8.1", 100.125, 1030) is None
    assert await restored.async_value("Ei1_1.8.1", 100.126, 1040) == 100.125

    # Same config entry, explicit one-time reset after verified meter change.
    config.add_to_hass(hass)
    hass.config_entries.async_update_entry(
        config,
        options={
            CONF_COUNTER_GUARD: True,
            CONF_COUNTER_GUARD_GENERATION: "reset-example",
        },
    )
    reset = await async_create_guard(hass, config)
    assert await reset.async_value("Ei1_1.8.1", 2, 1050) is None
    assert await reset.async_value("Ei1_1.8.1", 2.001, 1060) == 2
    restarted = await async_create_guard(hass, config)
    assert await restarted.async_value("Ei1_1.8.1", 0, 1070) is None
    assert await restarted.async_value("Ei1_1.8.1", 2.002, 1080) is None
    assert await restarted.async_value("Ei1_1.8.1", 2.003, 1090) == 2.002


async def test_write_failure_does_not_release_sample(hass: HomeAssistant, caplog):
    guard = GuardStorage(hass, entry(counter_guard=True))
    guard._store.async_load = AsyncMock(return_value=None)
    guard._store.async_save = AsyncMock(side_effect=HomeAssistantError("write test"))
    await guard.async_load()
    assert await guard.async_value("Ei_1.8", 10, 1000) is None
    assert await guard.async_value("Ei_1.8", 10.001, 1010) is None
    assert "unable to persist confirmed counter" in caplog.text
    guard._store.async_save = AsyncMock()
    assert await guard.async_value("Ei_1.8", 10.002, 1020) is None
    assert await guard.async_value("Ei_1.8", 10.003, 1030) == 10.002
    assert await guard.async_value("Ei_1.8", 10.002, 1040) is None


async def test_invalid_storage_blocks_guard(hass: HomeAssistant, caplog):
    guard = GuardStorage(hass, entry(counter_guard=True))
    guard._store.async_load = AsyncMock(
        return_value={"anchors": {"Ei_1.8": {"value": -1, "time": 1000}}}
    )
    await guard.async_load()
    assert await guard.async_value("Ei_1.8", 10, 1010) is None
    assert "cannot load saved anchors" in caplog.text


async def test_existing_unreadable_storage_blocks_guard(hass: HomeAssistant):
    guard = GuardStorage(hass, entry(counter_guard=True))
    guard._store.async_load = AsyncMock(return_value=None)
    with patch(
        "custom_components.gplug_energy.guard_storage.Path.exists", return_value=True
    ):
        await guard.async_load()
    assert await guard.async_value("Ei_1.8", 10, 1010) is None


async def test_malformed_storage(hass: HomeAssistant):
    guard = GuardStorage(hass, entry(counter_guard=True))
    guard._store.async_load = AsyncMock(return_value={"anchors": None})
    await guard.async_load()
    assert await guard.async_value("Ei_1.8", 10, 1010) is None


async def test_refresh_unchanged_anchor(hass: HomeAssistant):
    guard = GuardStorage(hass, entry(counter_guard=True))
    guard._store.async_load = AsyncMock(
        return_value={"anchors": {"Ei_1.8": asdict(Reading(10, 1000))}}
    )
    guard._store.async_save = AsyncMock()
    await guard.async_load()
    assert await guard.async_value("Ei_1.8", 10, 1010) is None
    assert await guard.async_value("Ei_1.8", 10, 1020) == 10
    guard._store.async_save.assert_not_awaited()
    assert await guard.async_value("Ei_1.8", 10, 1310) == 10
    assert await guard.async_value("Ei_1.8", 10, 1320) == 10
    guard._store.async_save.assert_awaited_once()
