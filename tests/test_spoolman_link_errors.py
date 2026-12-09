"""Spoolman link failures are recorded and exposed (issue #27)."""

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


def _resp(code, text=""):
    req = httpx.Request("POST", "http://bambuddy/x")
    return httpx.Response(code, text=text, request=req)


def _driver(post, status_known=True):
    d = Driver.__new__(Driver)
    d._bambuddy_url = "http://bambuddy"
    d._bambuddy_printer_id = 1
    d._printer_serial = "SER"
    d._sync_enabled = False
    d._spoolman_enabled = True
    d._spoolman_status_known = status_known
    d._spoolman_last_refresh = None
    d._spoolman_link_errors = {}
    d._client = MagicMock()
    d._client.get = AsyncMock(return_value=_resp(500))
    d._client.post = post
    d._bb_get = AsyncMock(return_value={})
    d._get_fallback_spool_tag = MagicMock(return_value="abcd")
    d.log_debug = MagicMock()
    return d


@pytest.mark.asyncio
async def test_403_records_permission_hint(caplog):
    d = _driver(AsyncMock(return_value=_resp(403, "forbidden")))
    with caplog.at_level(logging.ERROR):
        await d._handle_spoolman_linking(0, 1, 7)
    err = d._spoolman_link_errors["0-1"]
    assert err["status_code"] == 403
    assert err["spool_id"] == 7
    assert "filaments:update" in err["message"]
    assert err["timestamp"]
    assert any(
        r.levelno == logging.ERROR and "filaments:update" in r.message
        for r in caplog.records
    )


@pytest.mark.asyncio
async def test_other_http_error_has_status_and_body():
    d = _driver(AsyncMock(return_value=_resp(500, "boom")))
    await d._handle_spoolman_linking(0, 0, 7)
    err = d._spoolman_link_errors["0-0"]
    assert err["status_code"] == 500
    assert "500" in err["message"] and "boom" in err["message"]


@pytest.mark.asyncio
async def test_success_clears_previous_error():
    d = _driver(AsyncMock(return_value=_resp(200)))
    d._record_spoolman_link_error(0, 1, 7, "old", 403)
    await d._handle_spoolman_linking(0, 1, 7)
    assert d._spoolman_link_errors == {}


@pytest.mark.asyncio
async def test_network_exception_recorded(caplog):
    d = _driver(AsyncMock(side_effect=httpx.ConnectError("down")))
    with caplog.at_level(logging.WARNING):
        await d._handle_spoolman_linking(2, 3, 9)
    err = d._spoolman_link_errors["2-3"]
    assert err["status_code"] is None
    assert "down" in err["message"]


@pytest.mark.asyncio
async def test_unlink_403_recorded_and_link_still_attempted():
    post = AsyncMock(side_effect=[_resp(403), _resp(200)])
    d = _driver(post)
    d._bb_get = AsyncMock(return_value={"linked": {"ABCD": {"id": 3}}})
    await d._handle_spoolman_linking(0, 0, 7)
    assert post.await_count == 2
    # the successful link afterwards clears the slot entry
    assert d._spoolman_link_errors == {}


@pytest.mark.asyncio
async def test_unlink_403_recorded_when_link_also_fails():
    post = AsyncMock(side_effect=[_resp(403), _resp(403)])
    d = _driver(post)
    d._bb_get = AsyncMock(return_value={"linked": {"ABCD": {"id": 3}}})
    await d._handle_spoolman_linking(0, 0, 7)
    assert "filaments:update" in d._spoolman_link_errors["0-0"]["message"]


@pytest.mark.asyncio
async def test_status_unknown_recorded():
    d = _driver(AsyncMock(), status_known=False)
    await d._handle_spoolman_linking(0, 0, 7)
    err = d._spoolman_link_errors["0-0"]
    assert "unknown" in err["message"]
    d._client.post.assert_not_awaited()
