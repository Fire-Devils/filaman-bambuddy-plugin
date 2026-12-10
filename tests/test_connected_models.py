"""Connected-model list for the per-model profile picker (issue #29)."""

import sys
import types
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

_PKG_DIR = Path(__file__).resolve().parents[1] / "bambuddy"
if "bambuddy" not in sys.modules:
    _pkg = types.ModuleType("bambuddy")
    _pkg.__path__ = [str(_PKG_DIR)]
    _pkg.__package__ = "bambuddy"
    sys.modules["bambuddy"] = _pkg

from bambuddy.driver import Driver  # noqa: E402


def _driver(printer_id: int, bb_id: int, model: str) -> Driver:
    driver = Driver.__new__(Driver)
    driver.printer_id = printer_id
    driver._bambuddy_url = "http://bambuddy"
    driver._bambuddy_printer_id = bb_id
    driver._printer_context_cache = {}
    driver._last_bambuddy_status = {}
    driver._debug_enabled = False
    driver._client = MagicMock()

    async def _bb_get(path: str):
        if path == f"/api/v1/printers/{bb_id}":
            return {"model": model}
        return None

    driver._bb_get = AsyncMock(side_effect=_bb_get)
    return driver


@pytest.mark.asyncio
async def test_x2d_printer_appears_in_connected_models():
    x2d = _driver(1, 10, "X2D")
    a1m = _driver(2, 11, "A1 Mini")
    x2d._peer_drivers = lambda: [x2d, a1m]

    result = await x2d.list_connected_models()

    assert result["count"] == 2
    assert {m["model"]: m["printer_ids"] for m in result["models"]} == {
        "A1MINI": [2],
        "X2D": [1],
    }
