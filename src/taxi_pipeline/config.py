import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = Path(os.environ.get("TAXI_DATA_DIR", ROOT / "data"))

RAW = DATA / "raw"
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
QUARANTINE = DATA / "quarantine"
GOLD = DATA / "gold"

# Data quality thresholds
MAX_TRIP_MINUTES = 360