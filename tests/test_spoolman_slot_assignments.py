"""Spoolman slot assignments against a simulated Bambuddy API (issue #27).

Scenarios adapted from regression tests contributed by @julzify91 in issue #27.
All HTTP calls are simulated.
"""

import asyncio
import json
import sys
import types
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio

_PKG_DIR = Path(__file__).resolve().parents[1] / "bambuddy"
if "bambuddy" not in sys.modules:
    _pkg = types.ModuleType("bambuddy")
    _pkg.__path__ = [str(_PKG_DIR)]
    _pkg.__package__ = "bambuddy"
    sys.modules["bambuddy"] = _pkg

from bambuddy.driver import (  # noqa: E402
    Driver,
    LINK_OK,
    LINK_REJECTED,
    LINK_SUPERSEDED,
)

ASSIGNMENTS = "/api/v1/spoolman/inventory/slot-assignments"
ROUTE_MISSING = {"detail": "Not Found"}


class BambuddyAPI:
    """Old link API locked, modern inventory API like Bambuddy's."""

    def __init__(self):
        self.rows = {(2, 0, 2): 72, (2, 0, 1): 8, (1, 0, 2): 7}
        self.calls = []
        self.post_status = 200
        self.post_body = {"detail": "Rejected"}
        self.save_on_failure = False
        self.readback = None

    async def request(self, request):
        body = json.loads(request.content) if request.content else None
        self.calls.append((request.method, request.url.path, body))
        assert request.headers["X-API-Key"] == "test-inventory-key"
        if request.method == "POST" and request.url.path == ASSIGNMENTS:
            if self.post_status != 200:
                if self.save_on_failure:
                    key = (body["printer_id"], body["ams_id"], body["tray_id"])
                    self.rows[key] = body["spoolman_spool_id"]
                return httpx.Response(self.post_status, json=self.post_body)
            key = (body["printer_id"], body["ams_id"], body["tray_id"])
            self.rows[key] = body["spoolman_spool_id"]
            return httpx.Response(200, json={"id": body["spoolman_spool_id"]})
        if request.method == "GET" and request.url.path == ASSIGNMENTS + "/all":
            assert dict(request.url.params) == {"printer_id": "2"}
            rows = self.readback if self.readback is not None else [
                dict(printer_id=p, ams_id=a, tray_id=t, spoolman_spool_id=s)
                for (p, a, t), s in self.rows.items() if p == 2
            ]
            return httpx.Response(200, json=rows)
        # Any /link, /unlink or native inventory call is a regression here.
        return httpx.Response(403, json={"detail": "API-key permission denied"})


@pytest_asyncio.fixture
async def fixture_driver():
    api = BambuddyAPI()
    driver = Driver(1, {
        "bambuddy_url": "https://bambuddy.invalid",
        "api_key": "test-inventory-key",
        "printer_id": 2,
        "sync_enabled": "disabled",
        "printer_write_mode": "full",
    }, lambda _event: None)
    driver._spoolman_enabled = True
    driver._spoolman_status_known = True
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(api.request), headers=driver._headers
    ) as client:
        driver._client = client
        yield driver, api


@pytest.mark.asyncio
@pytest.mark.parametrize("ams_id,tray_id", [(0, 3), (128, 0), (129, 0), (255, 0), (255, 1)])
async def test_ht_and_external_slots_keep_their_ids(fixture_driver, ams_id, tray_id):
    driver, api = fixture_driver
    assert await driver._handle_spoolman_linking(ams_id, tray_id, 41) == LINK_OK
    assert api.rows[(2, ams_id, tray_id)] == 41
    # The single-slot GET only supports AMS ids 0..7; the /all list works for HT/external.
    assert api.calls[-1] == ("GET", ASSIGNMENTS + "/all", None)


@pytest.mark.asyncio
async def test_replacing_spool_upserts_same_slot_without_global_unlink(fixture_driver):
    driver, api = fixture_driver
    await driver._handle_spoolman_linking(0, 2, 41)
    await driver._handle_spoolman_linking(0, 2, 63)
    assert api.rows[(2, 0, 2)] == 63
    assert len(api.rows) == 3
    assert all(method != "DELETE" for method, _, _ in api.calls)
    assert all("unlink" not in path for _, path, _ in api.calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("attribute", ["_sync_enabled", "_spoolman_enabled"])
async def test_other_inventory_modes_are_not_modified(fixture_driver, attribute):
    driver, api = fixture_driver
    setattr(driver, attribute, attribute == "_sync_enabled")
    assert await driver._handle_spoolman_linking(0, 2, 41) == LINK_OK
    assert api.calls == []


@pytest.mark.asyncio
async def test_inventory_only_does_not_call_new_post(fixture_driver):
    driver, api = fixture_driver
    driver._apply_to_printer = False
    await driver._handle_spoolman_linking(0, 2, 41)
    assert all(path != ASSIGNMENTS for _, path, _ in api.calls)


@pytest.mark.asyncio
async def test_concurrent_swaps_serialize_and_newest_assignment_wins(fixture_driver):
    driver, api = fixture_driver
    started = asyncio.Event()
    release = asyncio.Event()
    original_post = driver._bb_post

    async def blocked_post(path, body):
        if body["spoolman_spool_id"] == 41:
            started.set()
            await release.wait()
        return await original_post(path, body)

    driver._bb_post = blocked_post
    driver._slot_configure_gen["0-2"] = 1
    older = asyncio.create_task(driver._handle_spoolman_linking(0, 2, 41, expected_gen=1))
    newer = None
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        driver._slot_configure_gen["0-2"] = 2
        newer = asyncio.create_task(driver._handle_spoolman_linking(0, 2, 63, expected_gen=2))
        release.set()
        assert await asyncio.wait_for(older, timeout=2) == LINK_SUPERSEDED
        assert await asyncio.wait_for(newer, timeout=2) == LINK_OK
        assert api.rows[(2, 0, 2)] == 63
    finally:
        release.set()
        for task in [older, newer]:
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(*(t for t in [older, newer] if t is not None), return_exceptions=True)


@pytest.mark.asyncio
async def test_assignment_finishes_before_final_printer_configuration(fixture_driver, monkeypatch):
    driver, api = fixture_driver
    tasks = []
    create_task = asyncio.create_task

    def track_task(coroutine):
        task = create_task(coroutine)
        tasks.append(task)
        return task

    monkeypatch.setattr(asyncio, "create_task", track_task)

    async def configure(*_args, **_kwargs):
        assert api.rows[(2, 0, 2)] == 41
        assert api.calls[-1] == ("GET", ASSIGNMENTS + "/all", None)

    driver._send_assignment = AsyncMock(side_effect=configure)
    driver._update_spool_location = AsyncMock()
    driver._verify_assign_configure = AsyncMock()
    try:
        await driver._assign_or_configure(0, 2, {"id": 41})
        driver._send_assignment.assert_awaited_once()
        driver._update_spool_location.assert_awaited_once_with(41, 0, 2)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_rejected_assignment_keeps_old_owner_and_location_and_raises(fixture_driver):
    driver, api = fixture_driver
    api.post_status = 403
    driver._slot_to_filaman_spool["0-2"] = 72
    driver._restore_spool_location = AsyncMock()
    driver._send_assignment = AsyncMock()
    driver._update_spool_location = AsyncMock()

    with pytest.raises(RuntimeError, match="inventory:update"):
        await driver._assign_or_configure(0, 2, {"id": 41})

    assert driver._slot_to_filaman_spool["0-2"] == 72
    driver._restore_spool_location.assert_not_awaited()
    driver._send_assignment.assert_not_awaited()
    driver._update_spool_location.assert_not_awaited()
    assert "0-2" not in driver._slot_configure_inflight
    assert driver.health()["spoolman_link_errors"][0]["status_code"] == 403


@pytest.mark.asyncio
async def test_post_500_with_saved_readback_continues(fixture_driver):
    driver, api = fixture_driver
    api.post_status = 500
    api.save_on_failure = True
    driver._send_assignment = AsyncMock()
    driver._update_spool_location = AsyncMock()
    driver._verify_assign_configure = AsyncMock()
    await driver._assign_or_configure(0, 2, {"id": 41})
    driver._send_assignment.assert_awaited_once()
    driver._update_spool_location.assert_awaited_once_with(41, 0, 2)
    assert driver.health()["spoolman_link_errors"] == []


@pytest.mark.asyncio
async def test_404_printer_not_found_is_rejected_without_legacy(fixture_driver):
    driver, api = fixture_driver
    api.post_status = 404
    api.post_body = {"detail": "Printer not found"}
    assert await driver._handle_spoolman_linking(0, 2, 41) == LINK_REJECTED
    assert [(m, p) for m, p, _ in api.calls] == [("POST", ASSIGNMENTS)]
    assert api.rows[(2, 0, 2)] == 72


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [404, 405])
async def test_missing_route_uses_legacy_link(fixture_driver, status):
    driver, api = fixture_driver
    api.post_status = status
    api.post_body = ROUTE_MISSING
    driver._get_fallback_spool_tag = lambda *_a: "abcd"
    await driver._handle_spoolman_linking(0, 2, 41)
    paths = [p for _, p, _ in api.calls]
    assert any(p.endswith("/spoolman/spools/41/link") for p in paths)
