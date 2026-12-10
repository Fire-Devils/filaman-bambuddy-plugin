"""Spoolman link failures are recorded and exposed (issue #27)."""

import asyncio
import logging
import sys
import types
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

_PKG_DIR = Path(__file__).resolve().parents[1] / "bambuddy"
if "bambuddy" not in sys.modules:
    _pkg = types.ModuleType("bambuddy")
    _pkg.__path__ = [str(_PKG_DIR)]
    _pkg.__package__ = "bambuddy"
    sys.modules["bambuddy"] = _pkg

from bambuddy.driver import Driver  # noqa: E402
from bambuddy.driver import LINK_OK, LINK_REJECTED, LINK_SUPERSEDED, LINK_UNVERIFIED  # noqa: E402


def _resp(code, text="", method="POST"):
    req = httpx.Request(method, "http://bambuddy/x")
    return httpx.Response(code, text=text, request=req, json=None if text else {})


def _row(spool=7, ams=0, tray=1, printer=1):
    return {"printer_id": printer, "ams_id": ams, "tray_id": tray, "spoolman_spool_id": spool}


def _driver(post=None, rows=None, status_known=True, apply=True):
    d = Driver.__new__(Driver)
    d._bambuddy_url = "http://bambuddy"
    d._bambuddy_printer_id = 1
    d._printer_serial = "SER"
    d._sync_enabled = False
    d._apply_to_printer = apply
    d._spoolman_enabled = True
    d._spoolman_status_known = status_known
    d._spoolman_last_refresh = None
    d._spoolman_link_errors = {}
    d._spoolman_assignment_locks = {}
    d._spoolman_legacy_logged = False
    d._slot_configure_gen = {}
    d._client = MagicMock()
    d._client.get = AsyncMock(return_value=_resp(500))
    d._client.post = AsyncMock(return_value=_resp(200))
    d._bb_post = post or AsyncMock(return_value={})
    d._bb_get = AsyncMock(return_value=rows if rows is not None else [_row()])
    d.log_debug = MagicMock()
    return d


def _status_error(code, text=""):
    return httpx.HTTPStatusError("x", request=httpx.Request("POST", "http://b/x"), response=_resp(code, text))


NOT_FOUND_ROUTE = '{"detail": "Not Found"}'


@pytest.mark.asyncio
async def test_success_posts_payload_verifies_and_clears_error():
    d = _driver()
    d._record_spoolman_link_error(0, 1, 7, "old", 403)
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK
    d._bb_post.assert_awaited_once_with(
        "/api/v1/spoolman/inventory/slot-assignments",
        {"spoolman_spool_id": 7, "printer_id": 1, "ams_id": 0, "tray_id": 1},
    )
    d._bb_get.assert_awaited_once_with(
        "/api/v1/spoolman/inventory/slot-assignments/all?printer_id=1"
    )
    assert d._spoolman_link_errors == {}


@pytest.mark.asyncio
async def test_post_403_records_inventory_update_hint_and_rejects(caplog):
    d = _driver(post=AsyncMock(side_effect=_status_error(403, "no")))
    with caplog.at_level(logging.ERROR):
        assert await d._handle_spoolman_linking(0, 1, 7) == LINK_REJECTED
    err = d._spoolman_link_errors["0-1"]
    assert err["status_code"] == 403 and err["spool_id"] == 7
    assert "inventory:update" in err["message"] and err["timestamp"]
    assert any(r.levelno == logging.ERROR and "inventory:update" in r.message for r in caplog.records)
    d._bb_get.assert_not_awaited()


@pytest.mark.asyncio
async def test_readback_403_hint_is_inventory_read_and_unverified(caplog):
    d = _driver()
    d._bb_get = AsyncMock(side_effect=_status_error(403))
    with caplog.at_level(logging.WARNING):
        assert await d._handle_spoolman_linking(0, 1, 7) == LINK_UNVERIFIED
    msg = d._spoolman_link_errors["0-1"]["message"]
    assert "inventory:read" in msg and "could not be verified" in msg
    assert any(r.levelno == logging.WARNING and "could not be verified" in r.message for r in caplog.records)


@pytest.mark.asyncio
async def test_post_500_without_saved_assignment_is_rejected(caplog):
    d = _driver(post=AsyncMock(side_effect=_status_error(500, "boom")), rows=[])
    with caplog.at_level(logging.ERROR):
        assert await d._handle_spoolman_linking(0, 0, 7) == LINK_REJECTED
    err = d._spoolman_link_errors["0-0"]
    assert err["status_code"] == 500 and "500" in err["message"]
    assert any(r.levelno == logging.ERROR for r in caplog.records)


@pytest.mark.asyncio
async def test_network_error_without_saved_assignment_is_rejected(caplog):
    d = _driver(post=AsyncMock(side_effect=httpx.ConnectError("down")), rows=[])
    with caplog.at_level(logging.WARNING):
        assert await d._handle_spoolman_linking(2, 3, 9) == LINK_REJECTED
    err = d._spoolman_link_errors["2-3"]
    assert err["status_code"] is None and "ConnectError" in err["message"]
    assert any(r.levelno == logging.WARNING for r in caplog.records)


@pytest.mark.asyncio
async def test_readback_mismatch_is_rejected():
    d = _driver(rows=[_row(spool=99)])
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_REJECTED
    assert "readback mismatch" in d._spoolman_link_errors["0-1"]["message"]


@pytest.mark.asyncio
async def test_status_unknown_recorded_no_post_is_unverified():
    d = _driver(status_known=False)
    assert await d._handle_spoolman_linking(0, 0, 7) == LINK_UNVERIFIED
    assert "unknown" in d._spoolman_link_errors["0-0"]["message"]
    d._bb_post.assert_not_awaited()


@pytest.mark.asyncio
async def test_superseded_returns_false_without_post():
    d = _driver()
    d._slot_configure_gen["0-1"] = 2
    assert await d._handle_spoolman_linking(0, 1, 7, expected_gen=1) == LINK_SUPERSEDED
    d._bb_post.assert_not_awaited()


@pytest.mark.asyncio
async def test_superseded_during_post_returns_false():
    d = _driver()

    async def post(path, body):
        d._slot_configure_gen["0-1"] = 5
        return {}

    d._bb_post = post
    assert await d._handle_spoolman_linking(0, 1, 7, expected_gen=0) == LINK_SUPERSEDED
    d._bb_get.assert_not_awaited()


@pytest.mark.asyncio
async def test_inventory_only_uses_legacy_link_not_new_post():
    d = _driver(apply=False)
    d._bb_get = AsyncMock(return_value={})
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK
    d._bb_post.assert_not_awaited()
    url = d._client.post.await_args.args[0]
    assert url.endswith("/api/v1/spoolman/spools/7/link")


@pytest.mark.asyncio
@pytest.mark.parametrize("code,body", [(404, NOT_FOUND_ROUTE), (405, "")])
async def test_missing_route_falls_back_to_legacy_and_logs_once(code, body, caplog):
    d = _driver(post=AsyncMock(side_effect=_status_error(code, body)))
    d._bb_get = AsyncMock(return_value={})
    with caplog.at_level(logging.INFO):
        assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK
        assert await d._handle_spoolman_linking(0, 2, 8) == LINK_OK
    assert d._client.post.await_count == 2
    assert d._client.post.await_args_list[0].args[0].endswith("/spools/7/link")
    notes = [r for r in caplog.records if "legacy Spoolman link" in r.message]
    assert len(notes) == 1


@pytest.mark.asyncio
async def test_legacy_403_records_filaments_update_hint(caplog):
    d = _driver(apply=False)
    d._bb_get = AsyncMock(return_value={})
    d._client.post = AsyncMock(return_value=_resp(403, "forbidden"))
    with caplog.at_level(logging.ERROR):
        assert await d._handle_spoolman_linking(0, 1, 7) == LINK_REJECTED
    err = d._spoolman_link_errors["0-1"]
    assert err["status_code"] == 403 and "filaments:update" in err["message"]
    assert any(r.levelno == logging.ERROR for r in caplog.records)


@pytest.mark.asyncio
async def test_legacy_unlinks_old_spool_and_success_clears_error():
    d = _driver(apply=False)
    d._record_spoolman_link_error(0, 1, 7, "old", 403)
    d._get_fallback_spool_tag = MagicMock(return_value="abcd")
    d._bb_get = AsyncMock(return_value={"linked": {"ABCD": {"id": 3}}})
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK
    urls = [c.args[0] for c in d._client.post.await_args_list]
    assert urls[0].endswith("/spools/3/unlink") and urls[1].endswith("/spools/7/link")
    assert d._spoolman_link_errors == {}


@pytest.mark.asyncio
async def test_sync_enabled_is_noop():
    d = _driver()
    d._sync_enabled = True
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK
    d._bb_post.assert_not_awaited()


@pytest.mark.asyncio
async def test_unexpected_error_is_recorded_and_does_not_raise():
    driver = _driver(rows=[])
    driver._bb_post = AsyncMock(side_effect=KeyError("boom"))
    assert await driver._handle_spoolman_linking(0, 2, 101) == LINK_REJECTED
    assert "KeyError" in driver._spoolman_link_errors["0-2"]["message"]


@pytest.mark.asyncio
async def test_post_500_with_saved_assignment_is_ok_and_clears_error(caplog):
    d = _driver(post=AsyncMock(side_effect=_status_error(500, "boom")))
    d._record_spoolman_link_error(0, 1, 7, "old", 500)
    with caplog.at_level(logging.WARNING):
        assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK
    assert d._spoolman_link_errors == {}
    assert any("assignment is saved" in r.message for r in caplog.records)


@pytest.mark.asyncio
async def test_post_network_error_with_saved_assignment_is_ok():
    d = _driver(post=AsyncMock(side_effect=httpx.ConnectError("down")))
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK


@pytest.mark.asyncio
async def test_post_500_and_readback_failure_is_rejected():
    d = _driver(post=AsyncMock(side_effect=_status_error(500)))
    d._bb_get = AsyncMock(side_effect=httpx.ConnectError("down"))
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_REJECTED
    assert "readback also failed" in d._spoolman_link_errors["0-1"]["message"]


@pytest.mark.asyncio
async def test_post_4xx_does_not_read_back_and_rejects():
    d = _driver(post=AsyncMock(side_effect=_status_error(422, "bad")))
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_REJECTED
    d._bb_get.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("body", ['{"detail": "Printer not found"}', "not json", ""])
async def test_other_404_is_rejected_without_legacy(body):
    d = _driver(post=AsyncMock(side_effect=_status_error(404, body)))
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_REJECTED
    d._client.post.assert_not_awaited()
    assert d._spoolman_link_errors["0-1"]["status_code"] == 404


@pytest.mark.asyncio
async def test_spoolman_disabled_is_ok_without_post():
    d = _driver()
    d._spoolman_enabled = False
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_OK
    d._bb_post.assert_not_awaited()


@pytest.mark.asyncio
async def test_invalid_ids_are_rejected():
    d = _driver()
    assert await d._handle_spoolman_linking(0, 1, 0) == LINK_REJECTED
    d._bb_post.assert_not_awaited()
    assert d._spoolman_link_errors["0-1"]["message"]


@pytest.mark.asyncio
async def test_legacy_5xx_and_network_failures_are_unverified():
    d = _driver(apply=False)
    d._bb_get = AsyncMock(return_value={})
    d._client.post = AsyncMock(return_value=_resp(500, "boom"))
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_UNVERIFIED
    d._client.post = AsyncMock(side_effect=httpx.ConnectError("down"))
    assert await d._handle_spoolman_linking(0, 1, 7) == LINK_UNVERIFIED
