"""Spoolman status is re-fetched when the startup fetch failed (issue #28)."""

import sys
import types
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, MagicMock

import pytest

_PKG_DIR = Path(__file__).resolve().parents[1] / "bambuddy"
if "bambuddy" not in sys.modules:
    _pkg = types.ModuleType("bambuddy")
    _pkg.__path__ = [str(_PKG_DIR)]
    _pkg.__package__ = "bambuddy"
    sys.modules["bambuddy"] = _pkg

from bambuddy.driver import Driver  # noqa: E402

import logging
import bambuddy.driver as drv


def _driver(get):
    d = Driver.__new__(Driver)
    d._bambuddy_url = "http://bambuddy"
    d._sync_enabled = False
    d._spoolman_enabled = False
    d._spoolman_status_known = False
    d._spoolman_last_refresh = None
    d._spoolman_url = ""
    d._client = MagicMock()
    d._client.get = get
    d._apply_to_printer = True
    d._bambuddy_printer_id = 1
    d._spoolman_assignment_locks = {}
    d._slot_configure_gen = {}
    d._spoolman_link_errors = {}
    d._spoolman_legacy_logged = False
    d._bb_post = AsyncMock(return_value={})  # new slot-assignment route
    d._bb_get = AsyncMock(return_value=[{"printer_id": 1, "ams_id": 0, "tray_id": 0, "spoolman_spool_id": 5}])
    d.log_debug = MagicMock()
    return d


def _resp(code, data=None):
    r = MagicMock()
    r.status_code = code
    r.json.return_value = data or {}
    return r


@pytest.mark.asyncio
async def test_refresh_results():
    d = _driver(AsyncMock(return_value=_resp(200, {"spoolman_enabled": True})))
    assert await d._refresh_spoolman_settings() is True
    assert d._spoolman_status_known
    d = _driver(AsyncMock(return_value=_resp(500)))
    assert await d._refresh_spoolman_settings() is None
    assert not d._spoolman_status_known
    d = _driver(AsyncMock(side_effect=RuntimeError("x")))
    assert await d._refresh_spoolman_settings() is None


@pytest.mark.asyncio
async def test_linking_recovers_after_failed_startup(monkeypatch):
    d = _driver(AsyncMock(return_value=_resp(200, {"spoolman_enabled": True})))
    assert await d._handle_spoolman_linking(0, 0, 5) == "ok"
    d._bb_post.assert_awaited_once()


@pytest.mark.asyncio
async def test_still_failing_warns_and_skips(caplog):
    d = _driver(AsyncMock(return_value=_resp(500)))
    with caplog.at_level(logging.WARNING):
        assert await d._handle_spoolman_linking(0, 0, 5) == "unverified"
    d._bb_post.assert_not_awaited()
    assert any("status is unknown" in r.message for r in caplog.records)


@pytest.mark.asyncio
async def test_retry_is_rate_limited(monkeypatch):
    get = AsyncMock(return_value=_resp(500))
    d = _driver(get)
    now = [1000.0]
    monkeypatch.setattr(drv.time, "monotonic", lambda: now[0])
    await d._handle_spoolman_linking(0, 0, 5)
    await d._handle_spoolman_linking(0, 0, 5)
    assert get.await_count == 1
    now[0] += 61
    await d._handle_spoolman_linking(0, 0, 5)
    assert get.await_count == 2


@pytest.mark.asyncio
async def test_known_disabled_does_not_refetch():
    get = AsyncMock()
    d = _driver(get)
    d._spoolman_status_known = True
    await d._handle_spoolman_linking(0, 0, 5)
    get.assert_not_awaited()
    d._bb_post.assert_not_awaited()



@pytest.mark.asyncio
async def test_usage_event_refreshes_unknown_status_and_skips_in_spoolman_mode():
    # After a failed startup check, a usage event must re-check the status
    # so Spoolman mode is respected instead of booking consumption twice.
    from unittest.mock import AsyncMock, MagicMock

    from bambuddy.driver import Driver

    driver = Driver.__new__(Driver)
    driver._bambuddy_url = "http://bambuddy"
    driver._spoolman_enabled = False
    driver._spoolman_status_known = False
    driver._spoolman_last_refresh = None
    driver._spoolman_url = ""
    resp = MagicMock(status_code=200)
    resp.json.return_value = {"spoolman_enabled": "true", "spoolman_url": "http://sm"}
    driver._client = MagicMock()
    driver._client.get = AsyncMock(return_value=resp)
    driver._report_consumption = AsyncMock()

    await driver._handle_spool_usage_logged({"event_id": "e1", "usage": [{"weight_used": 5}]})

    driver._client.get.assert_awaited_once()
    driver._report_consumption.assert_not_awaited()
