"""Issue #36: the Bambu/Generic fallback must not overwrite a specific AMS code."""

import asyncio
import sys
import types
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

_PKG_DIR = Path(__file__).resolve().parents[1] / "bambuddy"
if "bambuddy" not in sys.modules:
    _pkg = types.ModuleType("bambuddy")
    _pkg.__path__ = [str(_PKG_DIR)]
    _pkg.__package__ = "bambuddy"
    sys.modules["bambuddy"] = _pkg

from bambuddy import driver as drv  # noqa: E402
from bambuddy.driver import Driver  # noqa: E402


def _sent_code(hint, material):
    """Mirror of the fallback block in _send_assignment (bambu preference)."""
    fallback = drv._BAMBU_BRAND_SLICER_IDS.get(material.upper())
    applied = None
    if fallback and drv._keep_hint_over_fallback(hint, material):
        pass
    elif fallback and fallback != hint:
        hint, applied = fallback, fallback
    return hint, applied


def test_pla_wood_code_is_kept():
    assert _sent_code("GFA16", "PLA") == ("GFA16", None)


def test_petg_matte_code_is_kept():
    assert _sent_code("GFG03", "PETG") == ("GFG03", None)


def test_no_hint_still_falls_back():
    assert _sent_code(None, "PLA") == ("GFA00", "GFA00")


def test_third_party_code_still_falls_back():
    # SUN/P codes have no Studio system profile; keep the old fallback.
    assert not drv._keep_hint_over_fallback("SUN20013", "PLA")
    assert drv._keep_hint_over_fallback("GFA16", "PLA")


def test_hint_for_other_material_falls_back():
    assert _sent_code("GFG03", "PLA") == ("GFA00", "GFA00")


def test_specific_code_helper():
    assert drv._is_specific_tray_code("GFA16", "PLA")
    assert not drv._is_specific_tray_code("GFA00", "PLA")
    assert not drv._is_specific_tray_code("GFL99", "PLA")


def _driver(sent):
    d = Driver.__new__(Driver)
    d._slot_last_sent = {"0-0": sent}
    return d


def test_own_fallback_is_not_learned():
    d = _driver({"code": "GFA00", "code_is_fallback": True, "ts": 0})
    assert d._tray_is_own_fallback("0-0", "GFA00")


def test_manual_code_is_still_learned():
    d = _driver({"code": "GFA00", "code_is_fallback": True, "ts": 0})
    assert not d._tray_is_own_fallback("0-0", "GFA16")
    assert not d._tray_is_own_fallback("0-0", "SUN20013")
    d2 = _driver({"code": "GFA00", "code_is_fallback": False, "ts": 0})
    assert not d2._tray_is_own_fallback("0-0", "GFA00")


class _Row:
    def __init__(self, pid, value):
        self.printer_id = pid
        self.param_value = value


class _DB:
    def __init__(self, rows, material="PLA"):
        self.rows = rows
        self.added = []
        self.material = material

    async def get(self, model, _id):
        return SimpleNamespace(material_type=self.material)

    async def execute(self, _q):
        res = MagicMock()
        res.scalars.return_value.all.return_value = self.rows
        return res

    def add(self, obj):
        self.added.append(obj)


def _upsert(code, rows, material="PLA"):
    d = Driver.__new__(Driver)
    d._peer_printer_ids = lambda: [r.printer_id for r in rows]
    db = _DB(rows, material)
    changed = asyncio.run(d._upsert_filament_bambu_idx(db, 1, code))
    return changed


def test_basic_code_does_not_overwrite_specific_on_any_printer():
    rows = [_Row(1, "GFA16"), _Row(2, "GFA16")]
    assert _upsert("GFA00", rows) is False
    assert [r.param_value for r in rows] == ["GFA16", "GFA16"]


def test_basic_code_fills_empty_or_basic_row():
    rows = [_Row(1, "GFA16"), _Row(2, "GFA00")]
    _upsert("GFA00", rows)
    assert [r.param_value for r in rows] == ["GFA16", "GFA00"]


def test_manual_specific_code_is_learned():
    rows = [_Row(1, "GFA00"), _Row(2, "GFA00")]
    assert _upsert("GFA16", rows) is True
    assert [r.param_value for r in rows] == ["GFA16", "GFA16"]
