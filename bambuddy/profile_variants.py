"""Pure helpers for per-model Bambu cloud profile variant resolution (unit-testable)."""

from __future__ import annotations

import re
from typing import Any

# Stock/newer presets: ``BASE @BBL H2C 0.4 nozzle``
# Custom/legacy presets: ``BASE @Bambu Lab P2S 0.4 nozzle``
# Tolerances for real user names:
#   - optional space before ``@`` (``Green@BBL …``)
#   - optional space after vendor tag (``@BBLA1M``)
#   - trailing junk after nozzle (``nozzle-test``, ``nozzle - Kopieren``)
_CLOUD_VENDOR_AT = r"\s*@(?:Bambu Lab|BBL)\s*"
_CLOUD_PRESET_SUFFIX_RE = re.compile(
    rf"{_CLOUD_VENDOR_AT}(.+?) (\d+(?:\.\d+)?)\s*nozzle\b.*$",
    re.IGNORECASE,
)
_CLOUD_PRESET_MODEL_RE = re.compile(
    rf"{_CLOUD_VENDOR_AT}(.+?)$",
    re.IGNORECASE,
)

_KNOWN_PRINTER_MODEL_TOKENS: tuple[str, ...] = (
    "P2S",
    "H2DP",
    "H2D",
    "H2S",
    "H2C",
    "X2D",
    "X1C",
    "X1",
    "A1MINI",
    "A1",
    "P1S",
    "P1P",
    "P1",
    "P2",
)

# Alternate names Bambu Studio / Bambuddy use for the same machine.
# Stock filament presets use ``@BBL A1M``; printers/compatible_printers often
# say ``A1 Mini``; FilaMan stores the canonical token ``A1MINI``.
_MODEL_ALIASES: dict[str, str] = {
    "A1M": "A1MINI",
    "A1 MINI": "A1MINI",
    "H2D PRO": "H2DP",
    "H2DPRO": "H2DP",
    "X1 CARBON": "X1C",
}

STANDARD_NOZZLE_MM: tuple[float, ...] = (0.2, 0.4, 0.6, 0.8)
_STOCK_DEFAULT_NOZZLE_MM = 0.4


def _float_or_none(v: Any) -> float | None:
    try:
        return float(v) if v not in (None, "") else None
    except (ValueError, TypeError):
        return None


def _split_trailing_model_token(name: str) -> tuple[str, str]:
    """Split custom names like ``Mads TPU95 P2S`` (no ``@Bambu Lab`` suffix)."""
    stripped = (name or "").strip()
    if not stripped or " @" in stripped:
        return stripped, ""
    base, _, tail = stripped.rpartition(" ")
    if not base or not tail:
        return stripped, ""
    token = canonical_printer_model_token(tail)
    if not token or token.upper() != tail.strip().upper():
        return stripped, ""
    return base.strip(), token


def extract_profile_base_name(code_or_name: str | None) -> str:
    """Strip `` @Bambu Lab/BBL …`` suffix from a cloud preset name or code label."""
    if not code_or_name:
        return ""
    name = str(code_or_name).strip()
    m = re.search(_CLOUD_VENDOR_AT, name, flags=re.IGNORECASE)
    if m:
        return name[: m.start()].strip()
    base, _model = _split_trailing_model_token(name)
    return base


def is_cloud_setting_id(code: str | None) -> bool:
    """True for Bambu cloud slicer setting ids (PFUS/PFCN), not human base names."""
    if not code:
        return False
    upper = str(code).strip().upper()
    return upper.startswith(("PFUS", "PFCN"))


def coerce_profile_base_name(name: str | None, code: str | None = None) -> str:
    """Return a human profile base name for storage/display; never a PFUS/PFCN id."""
    if name:
        base = extract_profile_base_name(name)
        if base and not is_cloud_setting_id(base):
            return base
    if code and not is_cloud_setting_id(code):
        base = extract_profile_base_name(code)
        if base and not is_cloud_setting_id(base):
            return base
    return ""


def infer_default_base_name(
    profiles: dict[str, dict[str, str]], stored_default: str = ""
) -> str:
    """Pick the default profile base name shown in the UI.

    Stored defaults that are raw cloud setting ids (PFUS/PFCN) are ignored so a
    stale code cannot mask linked per-model human names.
    """
    stored = (stored_default or "").strip()
    if stored and not is_cloud_setting_id(stored):
        return stored
    linked = [
        e["base_name"]
        for e in profiles.values()
        if e.get("base_name")
        and not is_cloud_setting_id(e.get("base_name"))
        and e.get("source") != "override"
    ]
    if linked:
        counts: dict[str, int] = {}
        for name in linked:
            counts[name] = counts.get(name, 0) + 1
        return max(counts, key=counts.get)
    for entry in profiles.values():
        base = (entry.get("base_name") or "").strip()
        if base and not is_cloud_setting_id(base):
            return base
    return ""


def canonical_printer_model_token(raw: str | None) -> str:
    """Normalize a Bambuddy/machine string to an exact model token (e.g. P2S, H2C)."""
    if not raw:
        return ""
    s = str(raw).strip()
    for prefix in ("Bambu Lab ", "Bambu ", "BBL "):
        if s.upper().startswith(prefix.upper()):
            s = s[len(prefix) :].strip()
    # Strip trailing nozzle fragments (e.g. "H2C 0.4" or "H2C 0.4 nozzle").
    s = re.sub(
        r"\s+\d+(?:\.\d+)?(?:\s*mm)?(?:\s*nozzle)?\s*$",
        "",
        s,
        flags=re.IGNORECASE,
    ).strip()
    upper = s.upper()
    if upper in _MODEL_ALIASES:
        return _MODEL_ALIASES[upper]
    # Collapse spaces so "A1 Mini" → A1MINI before shorter tokens (e.g. A1) match.
    nospace = re.sub(r"\s+", "", upper)
    if nospace in _MODEL_ALIASES:
        return _MODEL_ALIASES[nospace]
    for token in sorted(_KNOWN_PRINTER_MODEL_TOKENS, key=len, reverse=True):
        if nospace == token.upper():
            return token
    known = {t.upper() for t in _KNOWN_PRINTER_MODEL_TOKENS}
    for token in sorted(_KNOWN_PRINTER_MODEL_TOKENS, key=len, reverse=True):
        if upper == token:
            return token
        if re.search(rf"(?:^|\s){re.escape(token)}(?:\s|$)", upper):
            return token
    parts = upper.split()
    if parts:
        last = parts[-1]
        if last in known:
            return last
    return upper if upper in known else ""


def preset_name_fits_model(name: str | None, printer_model: str | None) -> bool | None:
    """Whether a preset named *name* is bound to *printer_model*.

    Returns None when either side is unknown (unnamed preset, name without a
    model suffix, printer model not reported) so callers can tell "wrong
    model" apart from "cannot tell".
    """
    model = canonical_printer_model_token(printer_model)
    if not name or not model:
        return None
    _, preset_model, _ = parse_cloud_preset_name(name)
    if not preset_model:
        return None
    return preset_model.upper() == model.upper()


def preset_nozzle_fits(name: str | None, nozzle_mm: float | None) -> bool | None:
    """Whether a preset named *name* is for *nozzle_mm*.

    Returns None when the preset name has no nozzle or the printer nozzle is
    unknown. A different nozzle is False — callers must not send that preset.
    """
    if not name or nozzle_mm is None:
        return None
    _, _, preset_nozzle = parse_cloud_preset_name(name)
    if preset_nozzle is None:
        return None
    return abs(preset_nozzle - float(nozzle_mm)) < 0.05


def parse_cloud_preset_name(name: str) -> tuple[str, str, float | None]:
    """Parse cloud preset names with ``@BBL`` or ``@Bambu Lab`` model suffixes."""
    base = extract_profile_base_name(name)
    stripped = name.strip()
    m = _CLOUD_PRESET_SUFFIX_RE.search(stripped)
    if m:
        model_token = canonical_printer_model_token(_clean_model_fragment(m.group(1)))
        nozzle = _float_or_none(m.group(2))
        return base, model_token, nozzle
    m2 = _CLOUD_PRESET_MODEL_RE.search(stripped)
    if m2:
        model_token = canonical_printer_model_token(_clean_model_fragment(m2.group(1)))
        return base, model_token, None
    trailing_base, trailing_model = _split_trailing_model_token(stripped)
    if trailing_model:
        return trailing_base, trailing_model, None
    return base, "", None


def _clean_model_fragment(raw: str) -> str:
    """Strip copy/junk suffixes from a captured model fragment.

    Examples: ``A1M - Kopieren`` → ``A1M``; ``A1 Mini 0.4 Spezial`` → ``A1 Mini``.
    """
    s = (raw or "").strip()
    s = re.split(r"\s+[-–]\s+", s, maxsplit=1)[0].strip()
    s = re.sub(
        r"\s+\d+(?:\.\d+)?(?:\s*mm)?(?:\s*nozzle)?(?:\b.*)?$",
        "",
        s,
        flags=re.IGNORECASE,
    ).strip()
    return s


def compatible_printer_variants(preset: dict[str, Any]) -> set[tuple[str, float | None]]:
    """Keep each declared model paired with its own nozzle size."""
    compat = preset.get("compatible_printers")
    if not isinstance(compat, list):
        setting = preset.get("setting")
        if isinstance(setting, dict):
            compat = setting.get("compatible_printers")
    if not isinstance(compat, list):
        return set()
    variants = set()
    for entry in compat:
        if not isinstance(entry, str):
            continue
        token = canonical_printer_model_token(entry)
        if token:
            variants.add((token, _parse_compatible_printer_nozzle(entry)))
    return variants


def infer_preset_models(preset: dict[str, Any]) -> set[str]:
    """Prefer declared compatibility over printer names in the preset label."""
    declared = compatible_printer_variants(preset)
    if declared:
        return {model for model, _ in declared}
    name = (preset.get("name") or preset.get("displayName") or "").strip()
    _, model, _ = parse_cloud_preset_name(name)
    return {model} if model else set()


def preset_fits_printer(
    preset: dict[str, Any],
    name: str | None,
    model: str | None,
    nozzle_mm: float | None = None,
) -> bool | None:
    """Reject known mismatches; use the name only for missing metadata."""
    token = canonical_printer_model_token(model)
    declared = compatible_printer_variants(preset)
    if declared and token:
        sizes = {size for variant_model, size in declared if variant_model == token}
        if not sizes:
            return False
        if nozzle_mm is None:
            return True
        known_sizes = [size for size in sizes if size is not None]
        if known_sizes:
            return any(abs(size - nozzle_mm) < 0.05 for size in known_sizes)
        return preset_nozzle_fits(name, nozzle_mm) if preset_name_fits_model(name, token) else None
    model_fits = preset_name_fits_model(name, model)
    nozzle_fits = preset_nozzle_fits(name, nozzle_mm)
    if model_fits is False or nozzle_fits is False:
        return False
    return model_fits if model_fits is not None else nozzle_fits


def preset_applies_to_model(preset: dict[str, Any], model_token: str) -> bool:
    model_key = model_token.strip().upper()
    if not model_key:
        return True
    return model_key in infer_preset_models(preset)


def _parse_compatible_printer_nozzle(entry: str) -> float | None:
    """Extract nozzle mm from e.g. ``Bambu Lab H2C 0.4 nozzle``."""
    m = re.search(r"(\d+(?:\.\d+)?)\s*nozzle", str(entry), re.IGNORECASE)
    return _float_or_none(m.group(1)) if m else None


def effective_nozzle_mm(nozzle: float | None) -> float:
    """Stock model-only presets store ``None`` but mean the default 0.4 mm size."""
    return _STOCK_DEFAULT_NOZZLE_MM if nozzle is None else nozzle


def _model_only_preset_name(name: str) -> bool:
    stripped = name.strip()
    return " @" in stripped and not _CLOUD_PRESET_SUFFIX_RE.search(stripped)


def _is_model_variant_code(code: str, name: str) -> bool:
    """True for per-model cloud entries (custom PFUS/GF or any @BBL/@Bambu Lab suffix)."""
    if re.search(r"@\s*(?:Bambu Lab|BBL)\b", name, flags=re.IGNORECASE):
        return True
    if is_cloud_setting_id(code):
        return True
    return code.startswith("GF") and "@" in name


def build_variant_index_from_presets(
    presets: list[dict[str, Any]],
) -> dict[tuple[str, str, float | None], str]:
    """Build ``(base, model, nozzle) -> setting_id`` from cached cloud presets."""
    index: dict[tuple[str, str, float | None], str] = {}
    winners = {}
    for preset in presets:
        code = (preset.get("code") or "").strip()
        name = (preset.get("name") or "").strip()
        if not code or not name or not _is_model_variant_code(code, name):
            continue
        base, name_model, nozzle = parse_cloud_preset_name(name)
        if not base:
            continue
        pairs = compatible_printer_variants(preset)
        if not pairs and name_model:
            if code.startswith("GF") and _model_only_preset_name(name):
                nozzle = _STOCK_DEFAULT_NOZZLE_MM
            pairs = {(name_model, nozzle)}
        known_models = {model for model, size in pairs if size is not None}
        for model, size in pairs:
            if size is None and model in known_models:
                continue
            if size is None and model == name_model:
                size = nozzle
            key = (base.upper(), model, size)
            priority = (
                bool(preset.get("isCustom")),
                not preset.get("bundledStock"),
                model == name_model and nozzle is not None and size == nozzle,
            )
            # Unknown sizes have historically resolved as 0.4; don't let a
            # stock 0.4 row shadow a custom row stored under that legacy key.
            effective_key = (key[0], model, effective_nozzle_mm(size))
            previous = winners.get(effective_key)
            if previous is not None:
                previous_key, previous_priority = previous
                if previous_priority > priority:
                    continue
                index.pop(previous_key)
            winners[effective_key] = (key, priority)
            index[key] = code
    return index


def build_variant_groups_from_index(
    index: dict[tuple[str, str, float | None], str],
) -> dict[tuple[str, str], list[tuple[float | None, str]]]:
    """Group index entries by ``(base, model)`` with nozzles sorted ascending."""
    groups: dict[tuple[str, str], list[tuple[float | None, str]]] = {}
    for (base, model, nozzle), code in index.items():
        groups.setdefault((base, model), []).append((nozzle, code))
    for variants in groups.values():
        variants.sort(key=lambda x: (x[0] is None, x[0] if x[0] is not None else 0.0))
    return groups


def _nozzle_matches(a: float, b: float) -> bool:
    return a == b or round(a, 1) == round(b, 1)


def _nearest_standard_nozzle(nozzle_mm: float | None) -> float | None:
    if nozzle_mm is None:
        return _STOCK_DEFAULT_NOZZLE_MM
    for std in STANDARD_NOZZLE_MM:
        if _nozzle_matches(nozzle_mm, std):
            return std
    return None


def standard_nozzle_availability(
    groups: dict[tuple[str, str], list[tuple[float | None, str]]],
    base_name: str,
    model_token: str,
) -> dict[str, bool]:
    """Which standard sizes (0.2/0.4/0.6/0.8) exist in cloud for ``(base, model)``."""
    variants = groups.get(
        (base_name.strip().upper(), model_token.strip().upper()), []
    )
    available: set[float] = set()
    for raw_n, _ in variants:
        eff = effective_nozzle_mm(raw_n)
        for std in STANDARD_NOZZLE_MM:
            if _nozzle_matches(eff, std):
                available.add(std)
    return {f"{std:g}": std in available for std in STANDARD_NOZZLE_MM}


def _pick_closest_nozzle_variant(
    variants: list[tuple[float | None, str]],
    target: float | None,
) -> tuple[str | None, float | None, bool]:
    """Return ``(code, resolved_nozzle, exact_match)``."""
    if not variants:
        return None, None, False
    # Treat unresolved None nozzles as 0.4 mm stock default for matching.
    normalized = [
        (effective_nozzle_mm(n), c, n) for n, c in variants
    ]
    with_nozzle = [(eff, c, raw) for eff, c, raw in normalized if eff is not None]
    if target is not None and with_nozzle:
        for eff, c, raw in with_nozzle:
            if _nozzle_matches(eff, target):
                return c, raw if raw is not None else eff, True
        best = min(with_nozzle, key=lambda x: abs(x[0] - target))
        return best[1], best[2] if best[2] is not None else best[0], False
    for pref in (0.4, 0.2, 0.6, 0.8):
        for eff, c, raw in with_nozzle:
            if _nozzle_matches(eff, pref):
                return c, raw if raw is not None else eff, True
    if with_nozzle:
        eff, c, raw = with_nozzle[0]
        return c, raw if raw is not None else eff, False
    return variants[0][1], variants[0][0], False


def resolve_cloud_variant_detailed(
    index: dict[tuple[str, str, float | None], str],
    groups: dict[tuple[str, str], list[tuple[float | None, str]]],
    base_name: str,
    model_token: str,
    nozzle_mm: float | None = None,
) -> dict[str, Any]:
    """Resolve a cloud preset code with metadata for UI coverage badges."""
    empty: dict[str, Any] = {
        "code": None,
        "mapped": False,
        "nozzle_requested": nozzle_mm,
        "nozzle_resolved": None,
        "exact_nozzle": False,
        "fallback_nozzle": False,
        "standard_nozzles": standard_nozzle_availability(
            groups, base_name, model_token
        )
        if base_name and model_token
        else {f"{s:g}": False for s in STANDARD_NOZZLE_MM},
        "requested_nozzle_in_cloud": False,
    }
    if not base_name or not model_token:
        return empty
    base_key = base_name.strip().upper()
    model_key = model_token.strip().upper()
    group_key = (base_key, model_key)
    variants = groups.get(group_key, [])
    std_nozzles = standard_nozzle_availability(groups, base_name, model_token)
    req_std = _nearest_standard_nozzle(nozzle_mm)
    req_key = f"{req_std:g}" if req_std is not None else ""
    requested_in_cloud = bool(req_key and std_nozzles.get(req_key))
    if not variants:
        empty["standard_nozzles"] = std_nozzles
        empty["requested_nozzle_in_cloud"] = requested_in_cloud
        return empty
    code, resolved_nozzle, exact = _pick_closest_nozzle_variant(variants, nozzle_mm)
    if not code:
        empty["standard_nozzles"] = std_nozzles
        empty["requested_nozzle_in_cloud"] = requested_in_cloud
        return empty
    return {
        "code": code,
        "mapped": True,
        "nozzle_requested": nozzle_mm,
        "nozzle_resolved": resolved_nozzle,
        "exact_nozzle": exact,
        "fallback_nozzle": not exact and nozzle_mm is not None,
        "standard_nozzles": std_nozzles,
        "requested_nozzle_in_cloud": requested_in_cloud,
    }


def resolve_cloud_variant_from_index(
    index: dict[tuple[str, str, float | None], str],
    base_name: str,
    model_token: str,
    nozzle_mm: float | None = None,
    *,
    groups: dict[tuple[str, str], list[tuple[float | None, str]]] | None = None,
) -> str | None:
    """Look up a cloud variant; falls back to closest nozzle for the same model."""
    if groups is None:
        groups = build_variant_groups_from_index(index)
    detail = resolve_cloud_variant_detailed(
        index, groups, base_name, model_token, nozzle_mm
    )
    return detail.get("code")


def group_presets_by_base_name(
    presets: list[dict[str, Any]],
    *,
    model_token: str | None = None,
) -> list[dict[str, Any]]:
    """Dedupe cloud presets to one row per logical base name (optionally per model)."""
    model_key = model_token.strip().upper() if model_token else ""
    seen: dict[str, dict[str, Any]] = {}
    for preset in presets:
        code = (preset.get("code") or "").strip()
        name = (preset.get("name") or preset.get("displayName") or "").strip()
        if not code or not name:
            continue
        base = extract_profile_base_name(name)
        if not base:
            continue
        models_for = infer_preset_models(preset)
        if model_key:
            if not models_for or model_key not in models_for:
                continue
            preset_model = model_key
        else:
            _, parsed_model, _ = parse_cloud_preset_name(name)
            preset_model = next(iter(models_for), parsed_model or "")
        if not model_key and preset_model:
            dedupe_key = f"{base.upper()}|{preset_model.upper()}"
        else:
            dedupe_key = base.upper()
        if dedupe_key in seen:
            # Prefer a user custom over a stock GF* with the same base name so
            # "SUNLU PETG" customs are not hidden by the official @BBL A1M preset.
            if seen[dedupe_key].get("isCustom") or not preset.get("isCustom"):
                continue
        seen[dedupe_key] = {
            "code": code,
            "name": name,
            "displayName": base,
            "baseName": base,
            "model": preset_model or model_key,
            "isCustom": bool(preset.get("isCustom")),
        }
    return list(seen.values())


def filter_grouped_presets_for_model(
    grouped_presets: list[dict[str, Any]],
    groups: dict[tuple[str, str], list[tuple[float | None, str]]],
    model_token: str,
) -> list[dict[str, Any]]:
    """Keep only base names that have at least one indexed variant for ``model_token``."""
    model_key = model_token.strip().upper()
    compatible = {base for (base, model) in groups if model == model_key}
    return [
        p
        for p in grouped_presets
        if (p.get("baseName") or p.get("displayName") or "").upper() in compatible
        and (not p.get("model") or str(p.get("model")).upper() == model_key)
    ]


def uniform_variant_code(variants_by_model: dict[str, str]) -> str | None:
    """Return one PFUS only when every resolved model variant is identical."""
    codes = {str(c).strip() for c in variants_by_model.values() if c}
    if len(codes) == 1:
        return next(iter(codes))
    return None


def expected_cloud_preset_name(
    base_name: str, model_token: str, nozzle_mm: float | None = None
) -> str:
    """Cloud preset name the user should create when a variant is missing."""
    # Prefer the suffix Bambu Studio uses in stock/custom presets.
    display_model = {
        "A1MINI": "A1M",
    }.get(model_token.strip().upper(), model_token)
    nozzle = nozzle_mm if nozzle_mm is not None else 0.4
    if nozzle == 0.4:
        return (
            f"{base_name} @BBL {display_model} 0.4 nozzle "
            f"(stock presets on any model may use @BBL {display_model} only)"
        )
    return f"{base_name} @BBL {display_model} {nozzle:g} nozzle"


def is_override_profile_source(source: str | None) -> bool:
    """True when a per-model row is an explicit override (not linked to default)."""
    return (source or "").strip().lower() in ("override", "manual")


def normalize_profile_source_for_filament(source: str | None) -> str:
    """Map spool/filament profile sources to filament storage conventions."""
    return "override" if is_override_profile_source(source) else "linked"


def normalize_profiles_for_filament_copy(
    profiles: dict[str, dict[str, str]],
) -> dict[str, dict[str, str]]:
    """Copy profile map for filament storage, normalizing override/manual sources."""
    out: dict[str, dict[str, str]] = {}
    for model, entry in profiles.items():
        base = (entry.get("base_name") or "").strip()
        if not base:
            continue
        model_key = str(model).strip().upper()
        out[model_key] = {
            "base_name": base,
            "source": normalize_profile_source_for_filament(entry.get("source")),
        }
    return out


def extract_profile_overrides(
    profiles: dict[str, dict[str, str]],
) -> dict[str, str]:
    """Per-model override base names keyed by canonical model token."""
    return {
        str(model).strip().upper(): str(entry["base_name"]).strip()
        for model, entry in profiles.items()
        if is_override_profile_source(entry.get("source"))
        and (entry.get("base_name") or "").strip()
    }


def effective_profile_base_for_model(
    profiles: dict[str, dict[str, str]],
    model: str,
    default_base: str,
) -> tuple[str, str]:
    """Return ``(base_name, kind)`` for one connected model token."""
    model_key = model.strip().upper()
    entry = profiles.get(model_key) or {}
    base = (entry.get("base_name") or "").strip()
    source = (entry.get("source") or "").strip()
    if is_override_profile_source(source) and base:
        return base, "override"
    if base:
        return base, "linked" if source != "legacy" else "linked"
    if default_base:
        return default_base.strip(), "linked"
    return "", "none"


def compute_profile_backfill_diff(
    *,
    connected_models: list[str],
    source_default: str,
    source_profiles: dict[str, dict[str, str]],
    target_default: str,
    target_profiles: dict[str, dict[str, str]],
) -> dict[str, Any]:
    """Compare spool source vs filament target across all connected printer models."""
    src_default = (source_default or "").strip()
    tgt_default = (target_default or "").strip()
    default_changes = bool(src_default and src_default != tgt_default)

    model_changes: list[dict[str, str]] = []
    for model in sorted({m.strip().upper() for m in connected_models if m}):
        src_base, src_kind = effective_profile_base_for_model(
            source_profiles, model, src_default
        )
        tgt_base, tgt_kind = effective_profile_base_for_model(
            target_profiles, model, tgt_default
        )
        if not src_base:
            continue
        if src_base != tgt_base or src_kind != tgt_kind:
            model_changes.append(
                {
                    "model": model,
                    "from_base": tgt_base,
                    "from_kind": tgt_kind,
                    "to_base": src_base,
                    "to_kind": src_kind,
                }
            )

    filament_already_matches = not default_changes and not model_changes
    return {
        "default_changes": default_changes,
        "model_changes": model_changes,
        "filament_already_matches": filament_already_matches,
    }
