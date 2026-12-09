"""Weights and cost sent to Bambuddy are net, not gross (issue #1)."""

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


def _spool(**kw):
    fil = MagicMock()
    fil.material_type = "PLA"
    fil.manufacturer = None
    fil.filament_colors = []
    fil.manufacturer_color_name = None
    fil.printer_params = []
    fil.printer_initializations = []
    fil.extruder_temp_range_c = None
    fil.raw_material_weight_g = kw.pop("raw", None)
    fil.price = kw.pop("fprice", None)
    base = dict(
        id=1, filament=fil, rfid_uid=None, printer_params=[],
        initial_total_weight_g=None, empty_spool_weight_g=None,
        remaining_weight_g=None, purchase_price=None,
    )
    base.update(kw)
    return NS(**base)


def _map(spool):
    d = Driver.__new__(Driver)
    d.printer_id = 1
    return d._map_spool(spool)


def test_gross_and_tare_give_net_label_weight():
    p = _map(_spool(initial_total_weight_g=1250, empty_spool_weight_g=250, remaining_weight_g=600))
    assert p["label_weight"] == 1000
    assert p["weight_used"] == 400
    assert p["core_weight"] == 250


def test_no_tare_uses_filament_net_weight():
    p = _map(_spool(initial_total_weight_g=1250, remaining_weight_g=900, raw=1000))
    assert p["label_weight"] == 1000
    assert p["weight_used"] == 100
    assert "core_weight" not in p


def test_no_tare_no_filament_net_keeps_initial():
    p = _map(_spool(initial_total_weight_g=750))
    assert p["label_weight"] == 750
    assert "core_weight" not in p


def test_default_capacity():
    assert _map(_spool())["label_weight"] == 1000


def test_cost_from_purchase_price():
    p = _map(_spool(initial_total_weight_g=1250, empty_spool_weight_g=250, purchase_price=20))
    assert p["cost_per_kg"] == 20.0


def test_cost_from_filament_price():
    p = _map(_spool(raw=1000, fprice=25.5))
    assert p["cost_per_kg"] == 25.5


def test_cost_omitted_when_unknown():
    assert "cost_per_kg" not in _map(_spool())
    assert "cost_per_kg" not in _map(_spool(fprice=10))

