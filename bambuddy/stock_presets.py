"""Model/nozzle metadata for stock profiles shipped by Bambu Studio."""

import json
import logging
from functools import lru_cache
from pathlib import Path


logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def stock_presets() -> dict[str, dict]:
    """Load the packaged reference catalog without calling Bambu Cloud."""
    try:
        catalog = json.loads(Path(__file__).with_suffix(".json").read_text(encoding="utf-8"))
        return {
            code: {
                "code": code,
                "name": name,
                "displayName": name,
                "filament_id": filament_id,
                "compatible_printers": compatible,
                "isCustom": False,
                "bundledStock": True,
            }
            for code, (name, filament_id, compatible) in catalog["presets"].items()
        }
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        logger.warning("Could not load bundled Bambu stock profile metadata: %s", error)
        return {}
