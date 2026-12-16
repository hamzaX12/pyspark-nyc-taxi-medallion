"""Export small CSV samples of the gold tables so GitHub can render them as tables."""
import pandas as pd

from taxi_pipeline.config import GOLD, ROOT

OUT = ROOT / "sample_output"
MAX_ROWS = {"zone_hourly_demand": 200}  # the full table has ~74k rows: keep the 200 busiest
TABLES = ["zone_hourly_demand", "top_zones_by_hour", "daily_revenue_trend"]


def main() -> None:
    OUT.mkdir(exist_ok=True)
    for name in TABLES:
        df = pd.read_parquet(GOLD / name)
        if name in MAX_ROWS:
            df = df.sort_values("trips", ascending=False).head(MAX_ROWS[name])
        path = OUT / f"{name}.csv"
        df.to_csv(path, index=False)
        print(f"{name}: {len(df)} rows -> {path}")


if __name__ == "__main__":
    main()
