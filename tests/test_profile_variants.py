"""Unit tests for per-model cloud profile variant resolution."""

from profile_variants import (
    STANDARD_NOZZLE_MM,
    build_variant_groups_from_index,
    build_variant_index_from_presets,
    canonical_printer_model_token,
    coerce_profile_base_name,
    compute_profile_backfill_diff,
    expected_cloud_preset_name,
    extract_profile_base_name,
    extract_profile_overrides,
    filter_grouped_presets_for_model,
    group_presets_by_base_name,
    infer_default_base_name,
    infer_preset_models,
    is_cloud_setting_id,
    is_override_profile_source,
    normalize_profiles_for_filament_copy,
    parse_cloud_preset_name,
    preset_applies_to_model,
    preset_name_fits_model,
    preset_nozzle_fits,
    resolve_cloud_variant_detailed,
    resolve_cloud_variant_from_index,
    standard_nozzle_availability,
    uniform_variant_code,
)


SAMPLE_PRESETS = [
    {
        "code": "PFUS_P2S",
        "name": "SUNLU PLA PLUS GEN2 @Bambu Lab P2S 0.4 nozzle",
        "displayName": "SUNLU PLA PLUS GEN2 @Bambu Lab P2S 0.4 nozzle",
        "isCustom": False,
    },
    {
        "code": "PFUS_H2C",
        "name": "SUNLU PLA PLUS GEN2 @Bambu Lab H2C 0.4 nozzle",
        "displayName": "SUNLU PLA PLUS GEN2 @Bambu Lab H2C 0.4 nozzle",
        "isCustom": False,
    },
    {
        "code": "PFUS_P2_06",
        "name": "Generic PLA @Bambu Lab P2 0.6 nozzle",
        "displayName": "Generic PLA @Bambu Lab P2 0.6 nozzle",
        "isCustom": False,
    },
    {
        "code": "PFUS_P2S_06",
        "name": "SUNLU PLA PLUS GEN2 @Bambu Lab P2S 0.6 nozzle",
        "displayName": "SUNLU PLA PLUS GEN2 @Bambu Lab P2S 0.6 nozzle",
        "isCustom": False,
    },
]


def _index_and_groups():
    index = build_variant_index_from_presets(SAMPLE_PRESETS)
    groups = build_variant_groups_from_index(index)
    return index, groups


def test_extract_profile_base_name_strips_suffix() -> None:
    name = "SUNLU PLA PLUS GEN2 @Bambu Lab P2S 0.4 nozzle"
    assert extract_profile_base_name(name) == "SUNLU PLA PLUS GEN2"
    assert extract_profile_base_name("Generic PLA") == "Generic PLA"


def test_is_cloud_setting_id() -> None:
    assert is_cloud_setting_id("PFUSabc123")
    assert is_cloud_setting_id("PFCNxyz")
    assert not is_cloud_setting_id("SUNLU PLA PLUS GEN2")
    assert not is_cloud_setting_id("")


def test_coerce_profile_base_name_never_returns_pfus() -> None:
    full = "SUNLU PLA HS MATTE GEN2 @Bambu Lab P2S 0.4 nozzle"
    assert coerce_profile_base_name(full, "PFUSf831763192866d") == "SUNLU PLA HS MATTE GEN2"
    assert coerce_profile_base_name(None, "PFUSf831763192866d") == ""
    assert coerce_profile_base_name("Generic PLA", "PFUSx") == "Generic PLA"


def test_catalog_miss_does_not_write_pfus_into_profiles_by_model() -> None:
    """extract(name or code) stored PFUS as a display base on catalog miss.

    Assign/reflect/legacy infer now coerce; an empty result must skip the
    profiles_by_model write so the picker never shows a cloud setting id.
    """
    pfus = "PFUSf831763192866d"
    assert extract_profile_base_name(pfus) == pfus
    assert extract_profile_base_name(None) == ""
    base = coerce_profile_base_name(None, pfus)
    assert base == ""
    profiles: dict[str, dict[str, str]] = {}
    if base:
        profiles["P2S"] = {"base_name": base, "source": "reflect"}
    assert profiles == {}
    assert infer_default_base_name(profiles, pfus) == ""


def test_infer_default_base_name_ignores_stored_pfus() -> None:
    profiles = {
        "P2S": {"base_name": "SUNLU PLA HS MATTE GEN2", "source": "reflect"},
    }
    assert (
        infer_default_base_name(profiles, "PFUSf831763192866d")
        == "SUNLU PLA HS MATTE GEN2"
    )
    assert infer_default_base_name(profiles, "SUNLU PETG") == "SUNLU PETG"


def test_infer_skips_pfus_in_per_model_rows() -> None:
    profiles = {"P2S": {"base_name": "PFUSabc", "source": "reflect"}}
    assert infer_default_base_name(profiles, "") == ""


def test_canonical_printer_model_token_exact() -> None:
    assert canonical_printer_model_token("Bambu Lab P2S") == "P2S"
    assert canonical_printer_model_token("H2C") == "H2C"
    assert canonical_printer_model_token("P2") == "P2"


def test_canonical_printer_model_token_a1_mini_not_a1() -> None:
    assert canonical_printer_model_token("A1 Mini") == "A1MINI"
    assert canonical_printer_model_token("A1 mini") == "A1MINI"
    assert canonical_printer_model_token("A1MINI") == "A1MINI"
    assert canonical_printer_model_token("A1Mini") == "A1MINI"
    assert canonical_printer_model_token("A1M") == "A1MINI"
    assert canonical_printer_model_token("Bambu Lab A1 Mini") == "A1MINI"
    assert canonical_printer_model_token("Bambu Lab A1 Mini 0.4 nozzle") == "A1MINI"
    assert canonical_printer_model_token("A1") == "A1"
    assert canonical_printer_model_token("Bambu Lab A1") == "A1"


def test_parse_cloud_preset_name_a1_mini() -> None:
    base, model, nozzle = parse_cloud_preset_name("Sunlu PLA @BBL A1 Mini 0.4 nozzle")
    assert base == "Sunlu PLA"
    assert model == "A1MINI"
    assert nozzle == 0.4
    base_m, model_m, nozzle_m = parse_cloud_preset_name(
        "Bambu PLA Basic @BBL A1M"
    )
    assert base_m == "Bambu PLA Basic"
    assert model_m == "A1MINI"
    assert nozzle_m is None
    base_mn, model_mn, nozzle_mn = parse_cloud_preset_name(
        "SUNLU PETG @BBL A1M 0.4 nozzle"
    )
    assert model_mn == "A1MINI"
    assert nozzle_mn == 0.4
    base2, model2, _ = parse_cloud_preset_name("Sunlu PLA @BBL A1 0.4 nozzle")
    assert model2 == "A1"


def test_a1m_stock_presets_index_under_a1mini() -> None:
    """Bambu Studio stock A1 Mini presets use @BBL A1M in the name."""
    presets = [
        {
            "code": "GFSA00_02",
            "name": "Bambu PLA Basic @BBL A1M",
            "compatible_printers": ["Bambu Lab A1 mini 0.4 nozzle"],
        },
        {
            "code": "PFUS_CUSTOM",
            "name": "SUNLU PETG Orange @BBL A1 Mini 0.4 nozzle",
        },
        {
            "code": "PFUS_A1MINI_NOSPACE",
            "name": "SUNLU PETG Orange @BBL A1Mini 0.4 nozzle",
        },
    ]
    index = build_variant_index_from_presets(presets)
    groups = build_variant_groups_from_index(index)
    grouped = group_presets_by_base_name(presets, model_token="A1MINI")
    filtered = filter_grouped_presets_for_model(grouped, groups, "A1MINI")
    bases = {p["baseName"] for p in filtered}
    assert "Bambu PLA Basic" in bases
    assert "SUNLU PETG Orange" in bases
    assert resolve_cloud_variant_from_index(
        index, "Bambu PLA Basic", "A1MINI", 0.4, groups=groups
    ) == "GFSA00_02"


def test_parse_cloud_preset_name_real_user_a1_mini_variants() -> None:
    """Real-world custom preset names seen on user installs."""
    cases = {
        "Stronghero3D PETG Translucent @Bambu Lab A1 mini 0.4 nozzle": (
            "Stronghero3D PETG Translucent", "A1MINI", 0.4,
        ),
        # Typo'd vendor tag without a space after BBL
        "Tecbears PETG Transparent Glas @BBLA1M 0.4 nozzle": (
            "Tecbears PETG Transparent Glas", "A1MINI", 0.4,
        ),
        "SUNLU PETG Orange @BBL A1Mini 0.4 nozzle": (
            "SUNLU PETG Orange", "A1MINI", 0.4,
        ),
        # Trailing junk / missing space before @
        "SUNLU PETG Cherry Red @BBL A1M 0.4 nozzle-test": (
            "SUNLU PETG Cherry Red", "A1MINI", 0.4,
        ),
        "Jayo PETG Olive Green@BBL A1M 0.4 nozzle": (
            "Jayo PETG Olive Green", "A1MINI", 0.4,
        ),
        "Bambu TPU 95A @BBL A1M - Kopieren": (
            "Bambu TPU 95A", "A1MINI", None,
        ),
    }
    for name, expected in cases.items():
        assert parse_cloud_preset_name(name) == expected, name


def test_group_presets_prefers_custom_over_stock_same_base() -> None:
    presets = [
        {
            "code": "GFSNLS08_06",
            "name": "SUNLU PETG @BBL A1M 0.2 nozzle",
            "isCustom": False,
        },
        {
            "code": "PFUScustom",
            "name": "SUNLU PETG @BBL A1 Mini 0.4 nozzle",
            "isCustom": True,
        },
    ]
    grouped = group_presets_by_base_name(presets, model_token="A1MINI")
    by_base = {p["baseName"]: p for p in grouped}
    assert by_base["SUNLU PETG"]["code"] == "PFUScustom"
    assert by_base["SUNLU PETG"]["isCustom"] is True


def test_canonical_printer_model_token_x1_carbon() -> None:
    assert canonical_printer_model_token("X1 Carbon") == "X1C"
    assert canonical_printer_model_token("Bambu Lab X1 Carbon") == "X1C"
    assert canonical_printer_model_token("X1C") == "X1C"
    assert canonical_printer_model_token("X1") == "X1"


def test_canonical_printer_model_token_x2d() -> None:
    # Issue #29: X2D returned an empty token and vanished from the picker.
    assert canonical_printer_model_token("X2D") == "X2D"
    assert canonical_printer_model_token("x2d") == "X2D"
    assert canonical_printer_model_token("Bambu Lab X2D") == "X2D"
    assert canonical_printer_model_token("Bambu Lab X2D 0.4 nozzle") == "X2D"
    assert canonical_printer_model_token("A1 Mini") == "A1MINI"
    assert canonical_printer_model_token("H2D") == "H2D"


def test_parse_x2d_preset_names() -> None:
    assert parse_cloud_preset_name("Bambu PLA Basic @BBL X2D 0.4 nozzle") == (
        "Bambu PLA Basic", "X2D", 0.4,
    )
    assert parse_cloud_preset_name("SUNLU PETG @Bambu Lab X2D 0.6 nozzle") == (
        "SUNLU PETG", "X2D", 0.6,
    )
    assert extract_profile_base_name("Mads TPU95 X2D") == "Mads TPU95"


def test_model_collision_p2_not_p2s() -> None:
    index, groups = _index_and_groups()
    base = "Generic PLA"
    assert resolve_cloud_variant_from_index(index, base, "P2", 0.6, groups=groups) == "PFUS_P2_06"
    assert resolve_cloud_variant_from_index(index, base, "P2S", 0.4) is None


def test_resolve_cloud_variant_exact_nozzle() -> None:
    index, groups = _index_and_groups()
    base = "SUNLU PLA PLUS GEN2"
    assert resolve_cloud_variant_from_index(index, base, "P2S", 0.4, groups=groups) == "PFUS_P2S"
    assert resolve_cloud_variant_from_index(index, base, "H2C", 0.4, groups=groups) == "PFUS_H2C"


def test_resolve_cloud_variant_closest_nozzle() -> None:
    index, groups = _index_and_groups()
    base = "SUNLU PLA PLUS GEN2"
    detail = resolve_cloud_variant_detailed(index, groups, base, "P2S", 0.45)
    assert detail["code"] == "PFUS_P2S"
    assert detail["exact_nozzle"] is False
    assert detail["fallback_nozzle"] is True
    detail06 = resolve_cloud_variant_detailed(index, groups, base, "P2S", 0.6)
    assert detail06["code"] == "PFUS_P2S_06"
    assert detail06["exact_nozzle"] is True


def test_resolve_cloud_variant_fallback_any_nozzle_same_model() -> None:
    index, groups = _index_and_groups()
    base = "SUNLU PLA PLUS GEN2"
    detail = resolve_cloud_variant_detailed(index, groups, base, "P2S", 0.8)
    assert detail["code"] == "PFUS_P2S_06"
    assert detail["fallback_nozzle"] is True


BBL_H2C_PRESETS = [
    {
        "code": "GFSA00_22",
        "name": "Bambu PLA Basic @BBL H2C",
        "displayName": "Bambu PLA Basic @BBL H2C",
        "isCustom": False,
        "setting": {"compatible_printers": ["Bambu Lab H2C 0.4 nozzle"]},
    },
    {
        "code": "GFSA00_02",
        "name": "Bambu PLA Basic @BBL H2C 0.2 nozzle",
        "displayName": "Bambu PLA Basic @BBL H2C 0.2 nozzle",
        "isCustom": False,
    },
    {
        "code": "GFSA00_16",
        "name": "Bambu PLA Basic @BBL H2C 0.4 nozzle",
        "displayName": "Bambu PLA Basic @BBL H2C 0.4 nozzle",
        "isCustom": False,
    },
    {
        "code": "PFUS_H2C_06",
        "name": "SUNLU PLA PLUS GEN2 @BBL H2C 0.6 nozzle",
        "displayName": "SUNLU PLA PLUS GEN2 @BBL H2C 0.6 nozzle",
        "isCustom": True,
    },
]


def test_parse_bbl_h2c_preset_name() -> None:
    base, model, nozzle = parse_cloud_preset_name("Bambu PLA Basic @BBL H2C 0.4 nozzle")
    assert base == "Bambu PLA Basic"
    assert model == "H2C"
    assert nozzle == 0.4
    base2, model2, nozzle2 = parse_cloud_preset_name("Bambu PLA Basic @BBL H2C")
    assert base2 == "Bambu PLA Basic"
    assert model2 == "H2C"
    assert nozzle2 is None


def test_group_presets_includes_bbl_stock_and_builtins() -> None:
    presets = SAMPLE_PRESETS + BBL_H2C_PRESETS + [
        {"code": "GFL99", "name": "Generic PLA", "displayName": "Generic PLA", "isCustom": False},
    ]
    grouped_h2c = group_presets_by_base_name(presets, model_token="H2C")
    names = {p["baseName"] for p in grouped_h2c}
    assert "Bambu PLA Basic" in names
    assert "SUNLU PLA PLUS GEN2" in names
    assert "Generic PLA" not in names
    grouped_p2s = group_presets_by_base_name(presets, model_token="P2S")
    assert any(p["baseName"] == "SUNLU PLA PLUS GEN2" for p in grouped_p2s)
    assert "Generic PLA" not in {p["baseName"] for p in grouped_p2s}


def test_variant_index_includes_gf_bbl_codes() -> None:
    presets = BBL_H2C_PRESETS
    index = build_variant_index_from_presets(presets)
    groups = build_variant_groups_from_index(index)
    detail = resolve_cloud_variant_detailed(
        index, groups, "Bambu PLA Basic", "H2C", 0.4
    )
    assert detail["code"] == "GFSA00_16"
    assert detail["exact_nozzle"] is True
    assert resolve_cloud_variant_from_index(
        index, "SUNLU PLA PLUS GEN2", "H2C", 0.6, groups=groups
    ) == "PFUS_H2C_06"


def test_stock_bbl_without_nozzle_suffix_resolves_as_04() -> None:
    """Real stock presets omit 0.4 mm from the name (see compatible_printers)."""
    presets = [
        {
            "code": "GFSA00_22",
            "name": "Bambu PLA Basic @BBL H2C",
            "setting": {"compatible_printers": ["Bambu Lab H2C 0.4 nozzle"]},
        },
        {
            "code": "GFSA00_02",
            "name": "Bambu PLA Basic @BBL H2C 0.2 nozzle",
        },
        {
            "code": "GFSA00_06",
            "name": "Bambu PLA Basic @BBL H2C 0.6 nozzle",
        },
    ]
    index = build_variant_index_from_presets(presets)
    groups = build_variant_groups_from_index(index)
    detail = resolve_cloud_variant_detailed(
        index, groups, "Bambu PLA Basic", "H2C", 0.4
    )
    assert detail["code"] == "GFSA00_22"
    assert detail["exact_nozzle"] is True
    assert detail["nozzle_resolved"] == 0.4
    assert detail["standard_nozzles"]["0.4"] is True
    assert detail["standard_nozzles"]["0.2"] is True
    assert detail["standard_nozzles"]["0.6"] is True
    assert detail["standard_nozzles"]["0.8"] is False
    assert detail["requested_nozzle_in_cloud"] is True


def test_stock_p2s_without_nozzle_suffix_same_as_h2c() -> None:
    presets = [
        {
            "code": "GFL00_99",
            "name": "Bambu PLA Basic @BBL P2S",
            "setting": {"compatible_printers": ["Bambu Lab P2S 0.4 nozzle"]},
        },
        {
            "code": "GFL00_06",
            "name": "Bambu PLA Basic @BBL P2S 0.6 nozzle",
        },
    ]
    index = build_variant_index_from_presets(presets)
    groups = build_variant_groups_from_index(index)
    detail = resolve_cloud_variant_detailed(
        index, groups, "Bambu PLA Basic", "P2S", 0.4
    )
    assert detail["code"] == "GFL00_99"
    assert detail["exact_nozzle"] is True
    assert detail["standard_nozzles"]["0.4"] is True
    assert detail["standard_nozzles"]["0.6"] is True
    assert detail["standard_nozzles"]["0.2"] is False


def test_standard_nozzle_availability_all_missing_without_variants() -> None:
    groups: dict = {}
    avail = standard_nozzle_availability(groups, "Custom PLA", "H2C")
    assert avail == {f"{s:g}": False for s in STANDARD_NOZZLE_MM}


def test_filter_grouped_presets_for_model() -> None:
    presets = BBL_H2C_PRESETS + SAMPLE_PRESETS
    grouped = group_presets_by_base_name(presets, model_token="H2C")
    index = build_variant_index_from_presets(presets)
    groups = build_variant_groups_from_index(index)
    filtered = filter_grouped_presets_for_model(grouped, groups, "H2C")
    names = {p["baseName"] for p in filtered}
    assert "Bambu PLA Basic" in names
    assert "SUNLU PLA PLUS GEN2" in names
    assert "Generic PLA" not in names
    grouped_p2s = group_presets_by_base_name(presets, model_token="P2S")
    filtered_p2s = filter_grouped_presets_for_model(grouped_p2s, groups, "P2S")
    p2s_names = {p["baseName"] for p in filtered_p2s}
    assert "SUNLU PLA PLUS GEN2" in p2s_names
    assert "Bambu PLA Basic" not in p2s_names


def test_filter_grouped_presets_does_not_leak_other_model_rows() -> None:
    """When both model rows share a base name, H2C filter must not return the P2S row."""
    presets = BBL_H2C_PRESETS + SAMPLE_PRESETS
    grouped_all = group_presets_by_base_name(presets, model_token=None)
    index = build_variant_index_from_presets(presets)
    groups = build_variant_groups_from_index(index)
    filtered_h2c = filter_grouped_presets_for_model(grouped_all, groups, "H2C")
    for row in filtered_h2c:
        assert row.get("model", "H2C").upper() == "H2C"
    assert not any(p["baseName"] == "SUNLU PLA PLUS GEN2" and p.get("model") == "P2S" for p in filtered_h2c)


def test_canonical_model_strips_nozzle_tail() -> None:
    assert canonical_printer_model_token("H2C 0.4") == "H2C"
    assert canonical_printer_model_token("Bambu Lab H2C 0.4 nozzle") == "H2C"


def test_infer_preset_models_from_compatible_printers() -> None:
    preset = {
        "code": "GFSA00_22",
        "name": "Bambu PLA Basic @BBL H2C",
        "compatible_printers": ["Bambu Lab H2C 0.4 nozzle"],
    }
    assert infer_preset_models(preset) == {"H2C"}
    assert preset_applies_to_model(preset, "H2C")
    assert not preset_applies_to_model(preset, "P2S")


def test_expected_cloud_preset_name_for_ui() -> None:
    expected = expected_cloud_preset_name("My Custom PLA", "H2C", 0.4)
    assert "My Custom PLA @BBL H2C" in expected
    assert "0.4" in expected


def test_parse_cloud_preset_name() -> None:
    base, model, nozzle = parse_cloud_preset_name(
        "SUNLU PLA PLUS GEN2 @Bambu Lab P2S 0.4 nozzle"
    )
    assert base == "SUNLU PLA PLUS GEN2"
    assert model == "P2S"
    assert nozzle == 0.4


def test_trailing_model_token_custom_preset_name() -> None:
    """Custom cloud presets may embed model without @Bambu Lab suffix."""
    preset = {
        "code": "PFUSb064508e73b480",
        "name": "Mads TPU95 P2S",
        "displayName": "Mads TPU95 P2S (Custom)",
        "isCustom": True,
    }
    base, model, nozzle = parse_cloud_preset_name(preset["name"])
    assert base == "Mads TPU95"
    assert model == "P2S"
    assert nozzle is None
    assert infer_preset_models(preset) == {"P2S"}

    grouped = group_presets_by_base_name([preset], model_token="P2S")
    assert len(grouped) == 1
    assert grouped[0]["baseName"] == "Mads TPU95"

    index = build_variant_index_from_presets([preset])
    assert index[("MADS TPU95", "P2S", None)] == "PFUSb064508e73b480"
    groups = build_variant_groups_from_index(index)
    filtered = filter_grouped_presets_for_model(grouped, groups, "P2S")
    assert len(filtered) == 1
    assert filtered[0]["baseName"] == "Mads TPU95"


def test_uniform_variant_code() -> None:
    assert uniform_variant_code({"P2S": "A", "H2C": "A"}) == "A"
    assert uniform_variant_code({"P2S": "A", "H2C": "B"}) is None
    assert uniform_variant_code({}) is None


def test_group_presets_by_base_name_filters_model() -> None:
    grouped = group_presets_by_base_name(SAMPLE_PRESETS, model_token="P2S")
    assert len(grouped) == 1
    assert grouped[0]["baseName"] == "SUNLU PLA PLUS GEN2"
    assert grouped[0]["displayName"] == "SUNLU PLA PLUS GEN2"


def test_is_override_profile_source() -> None:
    assert is_override_profile_source("override")
    assert is_override_profile_source("manual")
    assert not is_override_profile_source("linked")
    assert not is_override_profile_source(None)


def test_normalize_profiles_for_filament_copy() -> None:
    raw = {
        "P2S": {"base_name": "Generic PLA", "source": "manual"},
        "X1C": {"base_name": "Generic PLA", "source": "linked"},
    }
    out = normalize_profiles_for_filament_copy(raw)
    assert out["P2S"]["source"] == "override"
    assert out["X1C"]["source"] == "linked"


def test_extract_profile_overrides_any_connected_model() -> None:
    profiles = {
        "A1MINI": {"base_name": "Sunlu ABS", "source": "override"},
        "P1S": {"base_name": "Sunlu ABS", "source": "linked"},
    }
    assert extract_profile_overrides(profiles) == {"A1MINI": "Sunlu ABS"}


def test_compute_profile_backfill_diff_uses_connected_models() -> None:
    connected = ["P2S", "H2C", "X1C"]
    source_profiles = {
        "P2S": {"base_name": "Sunlu ABS", "source": "linked"},
        "H2C": {"base_name": "Sunlu ABS Pro", "source": "override"},
        "X1C": {"base_name": "Sunlu ABS", "source": "linked"},
    }
    target_profiles = {
        "P2S": {"base_name": "Generic PLA", "source": "linked"},
    }
    diff = compute_profile_backfill_diff(
        connected_models=connected,
        source_default="Sunlu ABS",
        source_profiles=source_profiles,
        target_default="Generic PLA",
        target_profiles=target_profiles,
    )
    assert diff["default_changes"] is True
    assert diff["filament_already_matches"] is False
    models = {c["model"] for c in diff["model_changes"]}
    assert models == {"P2S", "H2C", "X1C"}


def test_compute_profile_backfill_diff_already_matches() -> None:
    connected = ["P2S", "A1"]
    profiles = {
        "P2S": {"base_name": "Sunlu PETG", "source": "linked"},
        "A1": {"base_name": "Sunlu PETG Special", "source": "override"},
    }
    diff = compute_profile_backfill_diff(
        connected_models=connected,
        source_default="Sunlu PETG",
        source_profiles=profiles,
        target_default="Sunlu PETG",
        target_profiles=profiles,
    )
    assert diff["filament_already_matches"] is True
    assert diff["model_changes"] == []


def test_preset_name_fits_model():
    p2s = "SUNLU PLA MATTE GEN2 @Bambu Lab P2S 0.4 nozzle"
    h2c = "SUNLU PLA MATTE GEN2 @Bambu Lab H2C 0.4 nozzle"
    assert preset_name_fits_model(h2c, "H2C") is True
    assert preset_name_fits_model(p2s, "H2C") is False
    assert preset_name_fits_model(p2s, "Bambu Lab P2S") is True
    assert preset_name_fits_model("Generic PLA", "H2C") is None
    assert preset_name_fits_model(None, "H2C") is None
    assert preset_name_fits_model(h2c, "") is None


def test_preset_nozzle_fits():
    h2c_04 = "SUNLU PLA MATTE GEN2 @Bambu Lab H2C 0.4 nozzle"
    h2c_06 = "Sunlu ASA @BBL H2C 0.6 nozzle"
    assert preset_nozzle_fits(h2c_04, 0.4) is True
    assert preset_nozzle_fits(h2c_06, 0.4) is False
    assert preset_nozzle_fits("Bambu ASA @BBL H2C", 0.4) is None
    assert preset_nozzle_fits(h2c_04, None) is None
