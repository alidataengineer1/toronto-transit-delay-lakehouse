"""Unit tests for the medallion transforms (pandas twin of the Spark job)."""

import pandas as pd
import pytest

from src.generate_data import generate_events
from src.transforms import (
    assert_quality,
    clean_silver,
    gold_by_cause,
    gold_by_route,
    gold_peak_pattern,
    run_quality_checks,
)


@pytest.fixture(scope="module")
def bronze():
    return generate_events(rows=800, days=7, seed=7)


@pytest.fixture(scope="module")
def silver(bronze):
    return clean_silver(bronze)


def test_generator_is_deterministic_and_shaped():
    a = generate_events(rows=50, days=3, seed=1)
    b = generate_events(rows=50, days=3, seed=1)
    assert a.equals(b)
    for col in ["event_id", "route", "station", "event_timestamp",
                "delay_minutes", "cause_code"]:
        assert col in a.columns


def test_silver_deduplicates_and_cleans(bronze, silver):
    # Generator injects duplicates + dirty rows, so Silver must shrink.
    assert len(silver) < len(bronze)
    assert silver["event_id"].is_unique
    assert silver["delay_minutes"].between(0, 240).all()
    assert set(silver["cause_code"].unique()) <= {
        "MECH", "SIG", "TRACK", "SEC", "WEATHER", "OPERATIONAL", "PASSENGER"}
    # No stray whitespace or lowercase survives cleaning.
    assert not silver["station"].str.startswith(" ").any()
    assert (silver["cause_code"] == silver["cause_code"].str.upper()).all()


def test_silver_enrichment_columns(silver):
    for col in ["event_date", "event_hour", "is_peak_hour", "delay_band"]:
        assert col in silver.columns
    peak = silver[silver["is_peak_hour"]]
    assert set(peak["event_hour"].unique()) <= {7, 8, 16, 17, 18}


def test_gold_aggregations_conserve_totals(silver):
    by_route = gold_by_route(silver)
    assert by_route["incidents"].sum() == len(silver)
    assert by_route["total_delay_minutes"].sum() == silver["delay_minutes"].sum()

    by_cause = gold_by_cause(silver)
    assert by_cause["incidents"].sum() == len(silver)

    peak = gold_peak_pattern(silver)
    assert peak["incidents"].sum() == len(silver)
    assert set(peak.columns) >= {"event_hour", "is_peak_hour", "incidents"}


def test_quality_checks_pass_on_clean_silver(silver):
    checks = run_quality_checks(silver)
    assert all(checks.values()), checks
    assert_quality(silver)  # must not raise


def test_quality_gate_catches_bad_data(silver):
    bad = silver.copy()
    bad.loc[bad.index[0], "delay_minutes"] = 9999
    checks = run_quality_checks(bad)
    assert checks["delay_within_bounds"] is False
    with pytest.raises(AssertionError):
        assert_quality(bad)
