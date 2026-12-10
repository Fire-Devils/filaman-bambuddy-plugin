"""Extract AMS preset metadata from an unpacked, pinned Bambu Studio release."""

import argparse
import json
import re
from pathlib import Path


SOURCE = "https://github.com/bambulab/BambuStudio/tree/7aff212e8ab491fb29065973e65de5e5fe0918b8"
TARGET = Path(__file__).resolve().parents[1] / "bambuddy" / "stock_presets.json"


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def filament_id(profile: dict, profiles: dict[str, dict]) -> str:
    seen = set()
    while not profile.get("filament_id"):
        name = profile["name"]
        if name in seen:
            raise ValueError(f"Cyclic inheritance for {name}")
        seen.add(name)
        profile = profiles[profile["inherits"]]
    return profile["filament_id"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("studio_root", type=Path)
    args = parser.parse_args()
    directory = args.studio_root / "resources" / "profiles"
    manifest = read_json(directory / "BBL.json")
    profiles = {
        entry["name"]: read_json(directory / "BBL" / entry["sub_path"])
        for entry in manifest["filament_list"]
    }

    rows = {}
    for profile in profiles.values():
        code = profile.get("setting_id", "")
        compatible = profile.get("compatible_printers")
        if not compatible or not re.fullmatch(r"GF[A-Z0-9]+(?:_[0-9]+)?", code):
            continue
        tray_code = filament_id(profile, profiles)
        if not re.fullmatch(r"GF[A-Z0-9]{2,6}", tray_code):
            continue
        if code in rows:
            raise ValueError(f"Duplicate stock setting ID: {code}")
        rows[code] = [profile["name"], tray_code, compatible]

    if not rows:
        raise ValueError("No compatible stock presets found")
    # One row per setting ID keeps the data-only diff easy to review.
    lines = [f'{{"source": {json.dumps(SOURCE)}, "presets": {{']
    lines.append(",\n".join(
        f"  {json.dumps(code)}: {json.dumps(row, ensure_ascii=False)}"
        for code, row in sorted(rows.items())
    ))
    lines.append("}}")
    TARGET.write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
