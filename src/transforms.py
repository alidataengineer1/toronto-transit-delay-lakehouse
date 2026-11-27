"""Core medallion transforms for the Toronto transit delay lakehouse.

These functions are deliberately engine-agnostic pandas implementations of
the same logic that `pipeline_spark.py` runs with PySpark + Delta Lake, so
the business rules can be unit-tested anywhere (including machines without
a JVM). One set of rules, two engines.

Layers:
    Bronze  raw events, as generated/landed (duplicates + dirty rows kept)
    Silver  cleaned, typed, deduplicated, enriched events
    Gold    business aggregations ready for dashboards
"""

from __future__ import annotations

import pandas as pd

VALID_CAUSES = {"MECH", "SIG", "TRACK", "SEC", "WEATHER", "OPERATIONAL", "PASSENGER"}
PEAK_HOURS = {7, 8, 16, 17, 18}
MAX_PLAUSIBLE_DELAY = 240  # minutes; anything above is treated as bad data


# --------------------------------------------------------------------------
# Silver: clean, type, deduplicate, enrich
# --------------------------------------------------------------------------
def clean_silver(bronze: pd.DataFrame) -> pd.DataFrame:
    """Bronze -> Silver.

    Rules:
      * event_timestamp parsed to datetime; unparseable rows dropped
      * cause_code trimmed + upper-cased; blank/unknown causes dropped
      * route/station trimmed; blank values dropped
      * delay_minutes must be within [0, 240]; outliers dropped
      * deduplicated on event_id (first occurrence wins -- retry-safe)
      * enriched with event_date, event_hour, is_peak_hour, delay_band
    """
    df = bronze.copy()
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], errors="coerce")
    df["cause_code"] = df["cause_code"].astype("string").str.strip().str.upper()
    df["route"] = df["route"].astype("string").str.strip()
    df["station"] = df["station"].astype("string").str.strip()
    df["delay_minutes"] = pd.to_numeric(df["delay_minutes"], errors="coerce")

    mask = (
        df["event_timestamp"].notna()
        & df["cause_code"].isin(VALID_CAUSES)
        & df["route"].notna() & (df["route"] != "")
        & df["station"].notna() & (df["station"] != "")
        & df["delay_minutes"].notna()
        & df["delay_minutes"].between(0, MAX_PLAUSIBLE_DELAY)
    )
    df = df.loc[mask].copy()

    # Retry-safe dedup: an event_id is an event; re-deliveries collapse.
    df = df.drop_duplicates(subset=["event_id"], keep="first")

    df["delay_minutes"] = df["delay_minutes"].astype(int)
    df["event_date"] = df["event_timestamp"].dt.date
    df["event_hour"] = df["event_timestamp"].dt.hour
    df["is_peak_hour"] = df["event_hour"].isin(PEAK_HOURS)
    df["delay_band"] = pd.cut(
        df["delay_minutes"],
        bins=[-1, 5, 10, 20, MAX_PLAUSIBLE_DELAY],
        labels=["<=5", "6-10", "11-20", ">20"],
    )
    return df.sort_values("event_timestamp").reset_index(drop=True)


# --------------------------------------------------------------------------
# Gold: aggregations
# --------------------------------------------------------------------------
def _agg(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    out = (
        df.groupby(keys, observed=True)
        .agg(
            incidents=("event_id", "count"),
            total_delay_minutes=("delay_minutes", "sum"),
            avg_delay_minutes=("delay_minutes", "mean"),
            max_delay_minutes=("delay_minutes", "max"),
            share_over_10_min=("delay_minutes", lambda s: round((s > 10).mean(), 4)),
        )
        .reset_index()
    )
    out["avg_delay_minutes"] = out["avg_delay_minutes"].round(2)
    return out.sort_values("total_delay_minutes", ascending=False).reset_index(drop=True)


def gold_by_route(silver: pd.DataFrame) -> pd.DataFrame:
    return _agg(silver, ["route"])


def gold_by_station(silver: pd.DataFrame) -> pd.DataFrame:
    return _agg(silver, ["route", "station"])


def gold_by_cause(silver: pd.DataFrame) -> pd.DataFrame:
    return _agg(silver, ["cause_code"])


def gold_peak_pattern(silver: pd.DataFrame) -> pd.DataFrame:
    """Incidents and delay load by hour of day, split peak vs off-peak."""
    out = _agg(silver, ["event_hour", "is_peak_hour"])
    return out.sort_values("event_hour").reset_index(drop=True)


# --------------------------------------------------------------------------
# Data-quality checks (used as pipeline gates)
# --------------------------------------------------------------------------
def run_quality_checks(silver: pd.DataFrame) -> dict[str, bool]:
    """Return named pass/fail checks for a Silver DataFrame."""
    checks = {
        "non_empty": len(silver) > 0,
        "no_null_event_id": bool(silver["event_id"].notna().all()),
        "event_id_unique": bool(silver["event_id"].is_unique),
        "delay_within_bounds": bool(silver["delay_minutes"].between(0, MAX_PLAUSIBLE_DELAY).all()),
        "causes_valid": bool(set(silver["cause_code"].unique()) <= VALID_CAUSES),
        "timestamps_parsed": bool(silver["event_timestamp"].notna().all()),
    }
    return checks


def assert_quality(silver: pd.DataFrame) -> None:
    """Raise AssertionError listing every failed check (pipeline gate)."""
    checks = run_quality_checks(silver)
    failed = [name for name, ok in checks.items() if not ok]
    if failed:
        raise AssertionError(f"Data-quality checks failed: {', '.join(failed)}")
