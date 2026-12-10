from unittest.mock import AsyncMock

import httpx
import pytest

from app.plugins.bambuddy.driver import Driver
from app.plugins.bambuddy.profile_variants import (
    build_variant_groups_from_index,
    build_variant_index_from_presets,
    preset_fits_printer,
    resolve_cloud_variant_detailed,
)
from app.plugins.bambuddy.stock_presets import stock_presets


@pytest.mark.parametrize(
    "model, material, ids",
    [
        ("X2D", "Bambu PLA Wood", (None, "GFSA16_12", "GFSA16_13", "GFSA16_13")),
        ("A1MINI", "Bambu PLA Wood", (None, "GFSA16_05", "GFSA16_05", "GFSA16_05")),
        ("X2D", "Bambu PLA Matte", ("GFSA01_20", "GFSA01_09", "GFSA01_11", "GFSA01_49")),
        ("A1MINI", "Bambu PLA Matte", ("GFSA01_03", "GFSA01_02", "GFSA01_02", "GFSA01_02")),
        ("X2D", "Bambu PETG Matte", ("GFSG03_45", "GFSG03_46", "GFSG03_48", "GFSG03_47")),
        ("A1MINI", "Bambu PETG Matte", ("GFSG03_03", "GFSG03_04", "GFSG03_05", "GFSG03_05")),
    ],
)
def test_stock_profile_resolves_each_supported_nozzle(model, material, ids):
    rows = stock_presets()
    index = build_variant_index_from_presets(list(rows.values()))
    groups = build_variant_groups_from_index(index)
    for diameter, expected in zip((0.2, 0.4, 0.6, 0.8), ids):
        result = resolve_cloud_variant_detailed(index, groups, material, model, diameter)
        if expected is None:
            assert result["fallback_nozzle"]
        else:
            assert result["exact_nozzle"]
            assert result["code"] == expected
        preset = rows[result["code"]]
        assert preset_fits_printer(preset, preset["name"], model, diameter) is bool(expected)


@pytest.mark.parametrize("stock_first", [False, True])
def test_custom_profile_keeps_priority_in_both_source_orders(stock_first):
    stock = stock_presets()["GFSA01_09"]
    custom = {
        "code": "PFUS12345678901234",
        "name": "Bambu PLA Matte @BBL X2D",
        "isCustom": True,
    }
    presets = [stock, custom] if stock_first else [custom, stock]
    index = build_variant_index_from_presets(presets)
    result = resolve_cloud_variant_detailed(
        index, build_variant_groups_from_index(index), "Bambu PLA Matte", "X2D", 0.4
    )
    assert result["code"] == custom["code"]


def test_shared_profile_never_pairs_a_model_with_another_models_nozzle():
    preset = {
        "code": "GFSA01_09",
        "name": "Bambu PLA Matte @BBL X2D 0.4 nozzle",
        "compatible_printers": ["Bambu Lab X2D 0.4 nozzle", "Bambu Lab A1 mini 0.8 nozzle"],
    }
    assert build_variant_index_from_presets([preset]) == {
        ("BAMBU PLA MATTE", "X2D", 0.4): preset["code"],
        ("BAMBU PLA MATTE", "A1MINI", 0.8): preset["code"],
    }
    assert preset_fits_printer(preset, preset["name"], "A1MINI", 0.4) is False


def test_h2d_pro_compatibility_does_not_match_h2d():
    preset = {
        "code": "GFSA01_09",
        "name": "Bambu PLA Matte @BBL H2D",
        "compatible_printers": ["Bambu Lab H2D Pro 0.4 nozzle"],
    }
    assert preset_fits_printer(preset, preset["name"], "H2DP", 0.4) is True
    assert preset_fits_printer(preset, preset["name"], "H2D", 0.4) is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "printer, model, diameter, base, material, setting_id, tray_id",
    [
        ("X2D", "X2D", "0.4", "Bambu PLA Wood", "PLA", "GFSA16_12", "GFA16"),
        ("A1 Mini", "A1MINI", "0.6", "Bambu PETG Matte", "PETG", "GFSG03_05", "GFG03"),
    ],
)
async def test_offline_picker_and_configure(
    monkeypatch, printer, model, diameter, base, material, setting_id, tray_id
):
    driver = Driver(1, {"bambuddy_url": "http://bambuddy.test", "printer_id": 7}, lambda _: None)
    monkeypatch.setattr(driver, "_load_saved_preset_names", lambda: {})
    monkeypatch.setattr(
        driver, "_read_filament_profiles_by_model",
        AsyncMock(return_value={model: {"base_name": base, "source": "override"}}),
    )
    monkeypatch.setattr(driver, "_persist_resolved_setting_id", AsyncMock())
    requests = []
    sent = []

    def respond(request):
        path = request.url.path.removeprefix("/api/v1/")
        requests.append((request.method, path))
        if path == "cloud/filaments":
            return httpx.Response(503)
        if path == "cloud/builtin-filaments":
            return httpx.Response(200, json=[])
        if path == "cloud/filament-id-map":
            return httpx.Response(200, json={})
        if path == "printers/7":
            return httpx.Response(200, json={"model": printer})
        if path == "printers/7/status":
            return httpx.Response(200, json={
                "active_extruder": 0, "nozzles": [{"nozzle_diameter": diameter}],
            })
        if path == "printers/7/slots/0/1/configure":
            sent.append(dict(request.url.params))
            return httpx.Response(200, json={})
        raise AssertionError(request.url)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        driver._client = client
        picker = await driver.list_cloud_presets(group="base", model=model)
        assert any(preset["baseName"] == base for preset in picker["presets"])
        await driver._send_assignment(0, 1, {
            "filament_id": 17,
            "material_type": material,
            "color": "ABCDE0",
            "bambu_idx": tray_id,
            "bambu_cali_idx": 3,
            "nozzle_temp_min": 200,
            "nozzle_temp_max": 230,
        })
    assert ("POST", "printers/7/slots/0/1/configure") in requests
    configured, = sent
    assert configured["tray_info_idx"] == tray_id
    assert configured["setting_id"] == setting_id
    assert configured["nozzle_diameter"] == diameter
    assert configured["cali_idx"] == "3"
    assert configured["nozzle_temp_max"] == "230"
    assert driver._cloud_presets_degraded
    driver._persist_resolved_setting_id.assert_awaited_once()


@pytest.mark.asyncio
async def test_live_extruder_updates_a_cached_printer_context():
    driver = Driver(1, {"bambuddy_url": "http://bambuddy.test", "printer_id": 7}, lambda _: None)
    driver._printer_context_cache = {7: {"model": "X2D", "nozzle_mm": 0.4}}
    driver._last_bambuddy_status = {
        "active_extruder": 1,
        "nozzles": [{"nozzle_diameter": "0.4"}, {"nozzle_diameter": "0.8"}],
    }
    assert (await driver._get_bambuddy_printer_context())["nozzle_mm"] == 0.8


@pytest.mark.asyncio
async def test_merge_enriches_stock_cloud_rows_and_keeps_custom_on_outage(monkeypatch):
    driver = Driver(1, {"bambuddy_url": "http://bambuddy.test", "printer_id": 7}, lambda _: None)
    monkeypatch.setattr(driver, "_save_preset_names", lambda _: None)
    monkeypatch.setattr(driver, "_load_saved_preset_names", lambda: {})
    stock = stock_presets()["GFSA16_12"]
    cloud_rows = [
        {"setting_id": stock["code"], "name": stock["name"]},
        {"setting_id": "PFUS12345678901234", "name": "Bambu PLA Wood @BBL X2D", "is_custom": True},
    ]
    monkeypatch.setattr(driver, "_bb_get", AsyncMock(side_effect=[[], cloud_rows, [], []]))
    entries = await driver._load_cloud_presets()
    matching_stock = [row for row in entries if row["code"] == stock["code"]]
    assert len(matching_stock) == 1
    assert matching_stock[0]["compatible_printers"] == stock["compatible_printers"]
    assert any(row["code"] == "PFUS12345678901234" for row in entries)
    assert await driver._load_cloud_presets(force=True) == entries
