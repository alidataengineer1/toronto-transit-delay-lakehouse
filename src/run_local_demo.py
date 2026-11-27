"""End-to-end local demo using the pandas twin of the Spark pipeline.

Generates synthetic events, then runs Bronze -> Silver -> Gold with the
data-quality gate, writing Parquet at each layer (falling back to CSV when
pyarrow is unavailable). Lets anyone run the full medallion flow on a
laptop with no Spark/JVM:

    python -m src.run_local_demo --rows 5000 --days 14
"""

from __future__ import annotations

import argparse
from pathlib import Path

from src.generate_data import generate_events
from src.transforms import (
    assert_quality,
    clean_silver,
    gold_by_cause,
    gold_by_route,
    gold_by_station,
    gold_peak_pattern,
)


def _write(df, path: Path) -> Path:
    try:
        df.to_parquet(path.with_suffix(".parquet"), index=False)
        return path.with_suffix(".parquet")
    except ImportError:
        df.to_csv(path.with_suffix(".csv"), index=False)
        return path.with_suffix(".csv")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--base-path", default="data/lakehouse")
    args = parser.parse_args()

    base = Path(args.base_path)
    for layer in ("bronze", "silver", "gold"):
        (base / layer).mkdir(parents=True, exist_ok=True)

    bronze_df = generate_events(rows=args.rows, days=args.days, seed=args.seed)
    bronze_file = _write(bronze_df, base / "bronze" / "events")

    silver_df = clean_silver(bronze_df)
    assert_quality(silver_df)  # gate: raises if any check fails
    silver_file = _write(silver_df, base / "silver" / "events")

    gold_tables = {
        "by_route": gold_by_route(silver_df),
        "by_station": gold_by_station(silver_df),
        "by_cause": gold_by_cause(silver_df),
        "peak_pattern": gold_peak_pattern(silver_df),
    }
    for name, table in gold_tables.items():
        _write(table, base / "gold" / name)

    dropped = len(bronze_df) - len(silver_df)
    print(f"Bronze: {len(bronze_df):,} raw events -> {bronze_file}")
    print(f"Silver: {len(silver_df):,} clean events "
          f"({dropped:,} duplicates/dirty rows removed) -> {silver_file}")
    print("Gold tables written: " + ", ".join(gold_tables))
    print("\nTop routes by total delay minutes:")
    print(gold_tables["by_route"].head(5).to_string(index=False))


if __name__ == "__main__":
    main()
