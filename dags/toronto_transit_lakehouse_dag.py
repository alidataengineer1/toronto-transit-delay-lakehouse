"""Airflow DAG: toronto_transit_lakehouse (daily medallion build).

Orchestration design
--------------------
Schedule      : daily at 05:30 America/Toronto, after the overnight feed
                window; `catchup=False` because each run rebuilds from the
                full Bronze landing zone and is idempotent by design.
Task graph    : generate_or_land >> bronze >> silver >> quality_gate >> gold
Retries       : 2 retries with exponential backoff on the Spark tasks;
                the quality gate has retries=0 -- bad data should fail
                loudly and page, never be retried into existence.
Idempotency   : Silver deduplicates on the natural key (event_id) and Gold
                tables are pure functions of Silver, so re-running any
                date produces the same outputs (safe backfills).
Data contract : the `quality_gate` task is a hard gate -- if any check in
                `src.transforms.run_quality_checks` fails, the DAG fails
                and Gold is never published from suspect Silver data.
Execution     : on Databricks, each Spark task maps to a DatabricksSubmitRun
                / SparkSubmitOperator call to `src/pipeline_spark.py` stages;
                locally the same callables run the pandas twin so the DAG
                logic itself is testable without a cluster.

This file is the orchestration *design in code*. It is syntax-verified in
this repo's build environment; running it requires an Airflow 2.x
scheduler with the project installed.
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # allows syntax checks / imports outside Airflow
    DAG = None  # type: ignore[assignment]
    PythonOperator = None  # type: ignore[assignment]

DEFAULT_ARGS = {
    "owner": "ali-ahmadi",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": False,  # alerting wired to the on-call channel in prod
}

SPARK_JOB = "src/pipeline_spark.py"


def _land_bronze(**context) -> None:
    """Land the day's raw events into Bronze (untouched, with lineage)."""
    # Production: SparkSubmitOperator -> pipeline_spark.bronze(...)
    # Local twin:
    from src.generate_data import generate_events

    df = generate_events(rows=5000, days=1, seed=42)
    df.to_csv("data/raw/events.csv", index=False)


def _build_silver(**context) -> None:
    """Clean, type, dedup and enrich Bronze -> Silver."""
    import pandas as pd

    from src.transforms import clean_silver

    bronze = pd.read_csv("data/raw/events.csv")
    silver = clean_silver(bronze)
    silver.to_parquet("data/lakehouse/silver/events.parquet", index=False)


def _quality_gate(**context) -> None:
    """Hard gate: raise (fail the DAG) if any Silver check fails."""
    import pandas as pd

    from src.transforms import assert_quality

    silver = pd.read_parquet("data/lakehouse/silver/events.parquet")
    assert_quality(silver)


def _build_gold(**context) -> None:
    """Publish the four Gold aggregation tables from gated Silver."""
    import pandas as pd

    from src.transforms import (
        gold_by_cause,
        gold_by_route,
        gold_by_station,
        gold_peak_pattern,
    )

    silver = pd.read_parquet("data/lakehouse/silver/events.parquet")
    for name, table in {
        "by_route": gold_by_route(silver),
        "by_station": gold_by_station(silver),
        "by_cause": gold_by_cause(silver),
        "peak_pattern": gold_peak_pattern(silver),
    }.items():
        table.to_parquet(f"data/lakehouse/gold/{name}.parquet", index=False)


if DAG is not None:
    with DAG(
        dag_id="toronto_transit_lakehouse",
        description="Daily Bronze->Silver->Gold build for transit delay analytics",
        default_args=DEFAULT_ARGS,
        start_date=datetime(2026, 11, 2),
        schedule="30 5 * * *",  # 05:30 daily
        catchup=False,
        max_active_runs=1,
        tags=["lakehouse", "medallion", "portfolio"],
    ) as dag:
        land_bronze = PythonOperator(task_id="land_bronze", python_callable=_land_bronze)
        build_silver = PythonOperator(task_id="build_silver", python_callable=_build_silver)
        quality_gate = PythonOperator(
            task_id="quality_gate",
            python_callable=_quality_gate,
            retries=0,  # fail loudly; never retry bad data into passing
        )
        build_gold = PythonOperator(task_id="build_gold", python_callable=_build_gold)

        land_bronze >> build_silver >> quality_gate >> build_gold
