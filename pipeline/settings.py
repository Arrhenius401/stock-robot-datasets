import json
import os
from pathlib import Path

ROOT = Path(os.environ["DATASET_WORK"])
MODEL_SRC = Path(os.environ["DATASET_MODEL_SRC"])
SETTINGS = json.loads(Path(os.environ["DATASET_CONFIG"]).read_bytes())
HORIZONS = tuple(SETTINGS["horizons"])
BENCHMARK = SETTINGS["benchmark"]
HOLDOUT_START = SETTINGS.get("holdout_start")

REFRESH = os.environ.get("DATASET_REFRESH") == "1"

CODES = tuple(filter(None, os.environ.get("DATASET_CODES", "").split(",")))

def scoring_thresholds():
    return {name: float(value) for name, value in SETTINGS["thresholds"].items()}
