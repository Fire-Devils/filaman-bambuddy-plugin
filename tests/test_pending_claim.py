"""One scale weigh arms several printers; only the first insert gets the spool."""

import asyncio
import inspect
import sys
import types
from functools import partial
from pathlib import Path
from threading import Lock
from unittest.mock import AsyncMock, MagicMock

_PKG_DIR = Path(__file__).resolve().parents[1] / "bambuddy"
if "bambuddy" not in sys.modules:
    _pkg = types.ModuleType("bambuddy")
    _pkg.__path__ = [str(_PKG_DIR)]
    _pkg.__package__ = "bambuddy"
    sys.modules["bambuddy"] = _pkg

from bambuddy.driver import Driver  # noqa: E402

_LOADED = {"id": 0, "tray_type": "PLA", "tray_color": "FF0000FF", "state": 11}
_EMPTY = {"id": 0, "tray_type": "", "tray_color": "", "state": 9}


def _armed_driver(printer_id, claim, url="http://bambuddy"):
    driver = Driver.__new__(Driver)
    driver.printer_id = printer_id
    driver._bambuddy_url = url
    driver._pending_spool_id = 7
    driver._pending_filament_data = {"id": 7}
    driver._pending_rfid_hex = None
    driver._pending_claim = claim
    driver._pending_timer = None
    driver._pending_poll_task = None
    driver._pending_slot_snapshot = {"0-0": Driver._tray_snapshot(_EMPTY)}
    driver._current_slots = []
    driver._slot_configure_inflight = {}
    driver._slot_configure_gen = {}
    driver.send_filament_to_tray = MagicMock()
    return driver


def _shared_claim():
    lock = Lock()
    return lock, partial(lock.acquire, False)


def test_core_can_detect_claim_support():
    # FilaMan inspects the signature; without it the driver counts as legacy.
    parameter = inspect.signature(Driver.assign_pending_spool).parameters["claim"]
    assert parameter.default is None
    assert parameter.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )


def test_any_armed_printer_can_win_and_the_other_drops_its_pending_spool():
    _, claim = _shared_claim()
    # Different Bambuddy URLs, so peer cleanup cannot disarm the first one.
    first = _armed_driver(1, claim, "http://a")
    second = _armed_driver(2, claim, "http://b")

    assert second._try_match_pending_tray("0-0", _LOADED) == (True, "slot-appeared")
    second._fire_pending_assignment(0, 0, "slot-appeared")
    second.send_filament_to_tray.assert_called_once()
    assert first._pending_spool_id == 7

    assert first._try_match_pending_tray("0-0", _LOADED) == (False, "")
    assert first._pending_spool_id is None
    assert first._pending_claim is None
    first.send_filament_to_tray.assert_not_called()


def test_tray_without_match_does_not_use_up_the_claim():
    lock, claim = _shared_claim()
    driver = _armed_driver(1, claim)

    assert driver._try_match_pending_tray("0-0", _EMPTY) == (False, "")
    assert not lock.locked()
    assert driver._pending_spool_id == 7
    assert driver._pending_claim is claim


def test_without_claim_matching_is_unchanged():
    driver = _armed_driver(1, None)
    assert driver._try_match_pending_tray("0-0", _LOADED) == (True, "slot-appeared")


def test_assign_stores_claim_and_timeout_drops_it():
    async def run():
        lock, claim = _shared_claim()
        driver = _armed_driver(1, None)
        driver._running = False
        driver._capture_pending_snapshot = AsyncMock()
        driver._on_task_done = lambda task: None

        await driver.assign_pending_spool(
            spool_id=8,
            filament_data={"rfid_uid": "04AABBCC"},
            timeout_seconds=0,
            claim=claim,
        )
        assert driver._pending_claim is claim

        await driver._pending_timer
        assert driver._pending_spool_id is None
        assert driver._pending_claim is None
        assert not lock.locked()

    asyncio.run(run())
