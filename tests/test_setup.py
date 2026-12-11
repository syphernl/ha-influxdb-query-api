"""
Tests for async_setup: where the InfluxDB connection settings come from.
"""
from unittest.mock import Mock

from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.influxdb_query_api import async_setup

ENTRY_DATA = {
    "api_version": "2",
    "url": "http://influx.lan:8086",
    "token": "entry-token",
    "organization": "entry-org",
    "bucket": "entry-bucket",
}


async def _setup(hass, config):
    views = []
    hass.http = Mock(register_view=views.append)
    ok = await async_setup(hass, config)
    return ok, views


async def test_ui_config_entry_supplies_the_connection(hass):
    MockConfigEntry(domain="influxdb", data=ENTRY_DATA).add_to_hass(hass)
    ok, views = await _setup(hass, {"influxdb": {"include": {"entity_globs": ["sensor.*"]}}})
    assert ok
    assert views[0].conf["token"] == "entry-token"
    assert views[0].conf["url"] == "http://influx.lan:8086"
    assert views[0].conf["include"] == {"entity_globs": ["sensor.*"]}


async def test_ui_config_entry_without_yaml_block(hass):
    MockConfigEntry(domain="influxdb", data=ENTRY_DATA).add_to_hass(hass)
    ok, views = await _setup(hass, {})
    assert ok
    assert views[0].conf["bucket"] == "entry-bucket"


async def test_yaml_only_still_works(hass):
    ok, views = await _setup(hass, {"influxdb": {"host": "h", "token": "yaml-token"}})
    assert ok
    assert views[0].conf["token"] == "yaml-token"


async def test_no_influxdb_at_all(hass):
    ok, views = await _setup(hass, {})
    assert not ok
    assert views == []
