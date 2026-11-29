import pytest

from app.plugins.bambuddy.driver import Driver


@pytest.mark.asyncio
async def test_spool_usage_logged_maps_bambuddy_id_and_builds_idempotency_key():
    driver = object.__new__(Driver)
    driver._bambuddy_printer_id = 3
    driver.printer_id = 7
    driver._spoolman_enabled = False
    driver._spoolman_enabled = False
    driver._slot_to_filaman_spool = {}
    calls = []
    driver._resolve_bambuddy_spool_id = lambda spool_id: _resolved(42, spool_id)
    driver._report_consumption = lambda spool, grams, **kw: _record(calls, spool, grams, kw)

    await driver._handle_spool_usage_logged({
        "type": "spool_usage_logged",
        "printer_id": 3,
        "event_id": "bambuddy:3:job-1",
        "usage": [{"spool_id": 17, "weight_used": 12.4, "ams_id": 0, "tray_id": 2}],
    })

    assert calls == [(42, 12.4, {"source_event_key": "bambuddy:3:job-1:0:17:0:2"})]


@pytest.mark.asyncio
async def test_spool_usage_logged_ignores_invalid_weight_and_unsafe_mapping():
    driver = object.__new__(Driver)
    driver._bambuddy_printer_id = 3
    driver._spoolman_enabled = False
    driver._modern_usage_event_ids = set()
    driver._legacy_consumption_tasks = {}
    driver._slot_to_filaman_spool = {}
    driver._resolve_bambuddy_spool_id = lambda _: _resolved(None, None)
    calls = []
    driver._report_consumption = lambda *args, **kw: _record(calls, *args, **kw)

    await driver._handle_spool_usage_logged({
        "printer_id": 3,
        "event_id": "event",
        "usage": [
            {"spool_id": 1, "weight_used": 0, "ams_id": 0, "tray_id": 0},
            {"spool_id": 2, "weight_used": "NaN", "ams_id": 0, "tray_id": 1},
            {"spool_id": 3, "weight_used": 5, "ams_id": 1, "tray_id": 1},
        ],
    })

    assert calls == []


async def _resolved(value, _expected):
    return value


async def _record(calls, spool, grams, kw):
    calls.append((spool, grams, kw))


@pytest.mark.asyncio
async def test_modern_print_complete_does_not_consume():
    driver = object.__new__(Driver)
    driver._spoolman_enabled = False
    driver._slot_to_filaman_spool = {"0-0": 42}
    driver._report_consumption = lambda *args, **kwargs: _record([], *args, **kwargs)

    await driver._handle_print_complete({"weight_used": 12.4}, event_id="run-1")


@pytest.mark.asyncio
async def test_modern_usage_without_bambuddy_spool_id_uses_slot_fallback():
    driver = object.__new__(Driver)
    driver._spoolman_enabled = False
    driver._modern_usage_event_ids = set()
    driver._legacy_consumption_tasks = {}
    driver._slot_to_filaman_spool = {"255-1": 99}
    driver._resolve_bambuddy_spool_id = lambda _: _resolved(None, None)
    calls = []
    driver._report_consumption = lambda spool, grams, **kw: _record(calls, spool, grams, kw)

    await driver._handle_spool_usage_logged({
        "printer_id": 3,
        "event_id": "run-2",
        "usage": [{"weight_used": 3.2, "ams_id": 255, "tray_id": 1}],
    })

    assert calls == [(99, 3.2, {"source_event_key": "run-2:0:None:255:1"})]


def _usage_driver(calls):
    driver = object.__new__(Driver)
    driver._bambuddy_printer_id = 3
    driver._spoolman_enabled = False
    driver._slot_to_filaman_spool = {}
    driver._resolve_bambuddy_spool_id = lambda spool_id: _resolved(42, spool_id)
    driver._report_consumption = lambda spool, grams, **kw: _record(calls, spool, grams, kw)
    return driver


def _keys(calls):
    return [kw["source_event_key"] for _, _, kw in calls]


_ITEM = {"spool_id": 17, "weight_used": 5.0, "ams_id": 0, "tray_id": 2}


@pytest.mark.asyncio
async def test_usage_without_event_id_gets_unique_key_per_event():
    calls = []
    driver = _usage_driver(calls)
    await driver._handle_spool_usage_logged({"usage": [dict(_ITEM)]})
    await driver._handle_spool_usage_logged({"usage": [dict(_ITEM)]})
    keys = _keys(calls)
    assert len(keys) == 2 and keys[0] != keys[1]
    assert all(k.startswith("legacy:") for k in keys)


@pytest.mark.asyncio
async def test_usage_with_event_id_redelivery_yields_identical_keys():
    calls = []
    driver = _usage_driver(calls)
    event = {"event_id": "ev-1", "usage": [dict(_ITEM)]}
    await driver._handle_spool_usage_logged(event)
    await driver._handle_spool_usage_logged(event)
    keys = _keys(calls)
    assert keys[0] == keys[1] == "ev-1:0:17:0:2"


@pytest.mark.asyncio
@pytest.mark.parametrize("event_id", ["ev-2", None])
async def test_usage_same_spool_and_slot_twice_in_one_event_has_distinct_keys(event_id):
    calls = []
    driver = _usage_driver(calls)
    event = {"usage": [dict(_ITEM), dict(_ITEM)]}
    if event_id:
        event["event_id"] = event_id
    await driver._handle_spool_usage_logged(event)
    keys = _keys(calls)
    assert len(keys) == 2 and keys[0] != keys[1]


@pytest.mark.asyncio
async def test_usage_blank_event_id_is_treated_as_missing():
    calls = []
    driver = _usage_driver(calls)
    await driver._handle_spool_usage_logged({"event_id": "  ", "usage": [dict(_ITEM)]})
    await driver._handle_spool_usage_logged({"event_id": "  ", "usage": [dict(_ITEM)]})
    keys = _keys(calls)
    assert keys[0] != keys[1]
    assert all(k.startswith("legacy:") for k in keys)


@pytest.mark.asyncio
@pytest.mark.parametrize("weight_used", [{"0-0": 4.0}, 4.0])
async def test_identical_legacy_print_complete_events_get_different_keys(weight_used):
    calls = []
    driver = _usage_driver(calls)
    driver._slot_to_filaman_spool = {"0-0": 42}
    payload = {"filename": "benchy.3mf", "weight_used": weight_used}
    await driver._handle_print_complete(dict(payload))
    await driver._handle_print_complete(dict(payload))
    keys = _keys(calls)
    assert len(keys) == 2 and keys[0] != keys[1]
