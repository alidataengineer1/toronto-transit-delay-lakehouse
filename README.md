# Toronto Transit Delay Lakehouse

![Python](https://img.shields.io/badge/Python-3.11%2B-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5-orange)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.x-00A7B5)
![Airflow](https://img.shields.io/badge/Orchestration-Airflow%202.x-017CEE)
![Tests](https://img.shields.io/badge/tests-6%20passing-brightgreen)
![Data](https://img.shields.io/badge/data-synthetic-lightgrey)
![License](https://img.shields.io/badge/license-MIT-green)

**A medallion-architecture (Bronze / Silver / Gold) lakehouse pipeline that turns messy transit delay events into trustworthy, dashboard-ready analytics — which routes and stations accumulate the most delay, what causes it, and how it concentrates in peak hours.**

Transit delay feeds are a perfect example of why raw data can't be reported on directly: the same incident gets delivered twice when a feed retries, cause codes arrive in mixed case with stray whitespace, and impossible values (negative delays) slip through. Every downstream number built on that feed is quietly wrong. This project solves it the way production data platforms do — land everything untouched in Bronze, enforce cleaning, typing, deduplication and quality gates in Silver, and publish pure aggregations in Gold — so every Gold figure can be traced back to one clean, deduplicated event.

> **Honest framing:** this is a **personal portfolio project** built on **synthetic data** generated in-repo (`src/generate_data.py`, seeded and reproducible). It demonstrates the production patterns I run in data-engineering work — medallion layering, retry-safe dedup, data-quality gates, partitioned Delta tables, Airflow orchestration. It is **not** a TTC system, uses no real TTC operational data, and makes no streaming/real-time claims.

📄 **[Project summary (PDF)](docs/project_summary.pdf)** — two-page overview with architecture, stack and results.

## Architecture

![Medallion architecture](docs/architecture.png)

```mermaid
flowchart LR
    A[Synthetic feed<br/>CSV events] --> B[(BRONZE<br/>raw + lineage)]
    B --> C[(SILVER<br/>cleaned, deduped,<br/>DQ-gated, partitioned)]
    C --> D[(GOLD by_route)]
    C --> E[(GOLD by_station)]
    C --> F[(GOLD by_cause)]
    C --> G[(GOLD peak_pattern)]
    D --> H[Dashboards / BI]
    E --> H
    F --> H
    G --> H
```

| Layer | Contents | Key rules |
|-------|----------|-----------|
| **Bronze** | Raw events exactly as landed, plus `_ingested_at` / `_source_file` lineage | No cleaning — the auditable source of truth |
| **Silver** | One row per real incident | Timestamp parsing, cause-code standardisation, range validation (0–240 min), **dedup on `event_id`**, enrichment (`event_date`, `event_hour`, `is_peak_hour`, `delay_band`), **data-quality gate** before publish, partitioned by `event_date` |
| **Gold** | Dashboard-ready aggregates | Incidents, total/avg/max delay, share of delays > 10 min — by route, station, cause, and hour-of-day peak pattern |

## Features

- 🥉🥈🥇 **Full medallion pipeline** in PySpark + Delta Lake (`src/pipeline_spark.py`)
- 🔁 **Retry-safe, idempotent processing** — dedup on the natural key `event_id`; re-runs and backfills produce identical outputs
- ✅ **Data-quality gates** — uniqueness, bounds, valid-code and parsing checks that *fail the pipeline* rather than publish bad data
- 🕐 **Peak-hour analytics** — delay load split by rush-hour vs off-peak patterns
- 🧪 **Tested business rules** — a pandas twin of the Spark logic (`src/transforms.py`) with 6 passing pytest tests, so the rules are verifiable anywhere
- 🎲 **Realistic synthetic data** — seeded generator that deliberately injects duplicates, casing/whitespace dirt and out-of-range values for the cleaning layer to handle
- ⏰ **Airflow orchestration in code** — a real DAG (`dags/`) with a hard quality-gate task, retries with backoff, and an idempotent daily schedule

## Data Engineering & Orchestration

**Medallion flow.** Each layer has a contract. Bronze never mutates: if a rule is ever questioned, the raw landing is still there to re-derive from. Silver owns *all* correctness — typing, validation, dedup, enrichment — so Gold stays a set of pure, cheap aggregations that any BI tool can read without re-implementing business logic.

**Incremental processing.** The pipeline is built to be re-run safely, which is what makes incremental loads and backfills boring (in the good way):

- Silver deduplicates on the natural key (`event_id`), so a re-delivered batch collapses into the events already published instead of double-counting them.
- Silver is partitioned by `event_date`, so daily incremental writes touch one partition, and date-range backfills rewrite only the affected partitions.
- Gold tables are pure functions of Silver and are overwritten deterministically — no stateful merge logic to drift.

**Data-quality gates.** `run_quality_checks` runs between Silver and Gold and checks: non-empty output, no null or duplicate `event_id`s, delays within plausible bounds (0–240), cause codes within the valid set, all timestamps parsed. In the Airflow DAG this is a dedicated `quality_gate` task with **retries = 0** — bad data fails loudly and Gold is never published from a suspect Silver.

**Scheduling / orchestration design.** The DAG in [`dags/toronto_transit_lakehouse_dag.py`](dags/toronto_transit_lakehouse_dag.py) runs daily at **05:30 America/Toronto**, after the overnight feed window:

```
land_bronze >> build_silver >> quality_gate >> build_gold
```

- `catchup=False` and `max_active_runs=1`: each run rebuilds from the full Bronze landing zone, so a missed day self-heals on the next run instead of needing a manual backfill.
- Spark tasks get 2 retries with exponential backoff (transient cluster/feed issues); the quality gate gets none (data problems are not transient).
- On Databricks, each task maps to a Spark submit of `src/pipeline_spark.py`; locally the same callables run the pandas twin, so the orchestration logic itself is testable without a cluster.

## Project structure

```
toronto-transit-delay-lakehouse/
├── README.md
├── requirements.txt
├── dags/
│   └── toronto_transit_lakehouse_dag.py   # Airflow DAG (daily medallion build)
├── docs/
│   ├── architecture.png                   # medallion architecture diagram
│   ├── chart_delays_by_cause.png          # Gold output: delay minutes by cause
│   ├── chart_peak_pattern.png             # Gold output: incidents by hour of day
│   └── project_summary.pdf                # 2-page project summary
├── src/
│   ├── generate_data.py                   # synthetic TTC-style delay event generator
│   ├── transforms.py                      # pandas twin: Silver cleaning, Gold aggs, DQ checks
│   ├── pipeline_spark.py                  # PySpark + Delta Lake medallion pipeline
│   └── run_local_demo.py                  # end-to-end local run (no JVM needed)
└── tests/
    └── test_transforms.py                 # pytest: generator, cleaning, Gold totals, DQ gate
```

## How to run

```bash
pip install -r requirements.txt

# 1. Generate synthetic raw data
python -m src.generate_data --rows 5000 --days 14 --out data/raw/events.csv

# 2a. Local end-to-end demo (pandas twin, Parquet layers, no JVM needed)
python -m src.run_local_demo --rows 5000 --days 14

# 2b. Spark + Delta version (Databricks or local Spark 3.x with a JVM)
spark-submit src/pipeline_spark.py --source data/raw/events.csv \
    --base-path data/lakehouse

# 3. Tests
python -m pytest tests/ -q        # 6 passed
```

## Example Gold-layer outputs

From a seeded synthetic run (5,000 generated events over 14 days → **5,050** Bronze rows including injected duplicates → **4,951** clean Silver events, 99 duplicates/dirty rows removed):

**Delays by route**

| route | incidents | total_delay_minutes | avg_delay_minutes | share_over_10_min |
|---|---|---|---|---|
| 85 Sheppard East (bus) | 741 | 5796 | 7.82 | 0.2294 |
| 100 Flemingdon Park (bus) | 702 | 5610 | 7.99 | 0.2778 |
| 504 King (streetcar) | 766 | 5507 | 7.19 | 0.2219 |
| Line 2 (Bloor-Danforth) | 707 | 5420 | 7.67 | 0.2574 |
| 501 Queen (streetcar) | 704 | 5398 | 7.67 | 0.2486 |
| Line 1 (Yonge-University) | 686 | 5040 | 7.35 | 0.2362 |
| 32 Eglinton West (bus) | 645 | 4860 | 7.53 | 0.2496 |

**Delays by cause**

| cause_code | incidents | total_delay_minutes | avg_delay_minutes |
|---|---|---|---|
| MECH | 1089 | 8178 | 7.51 |
| SIG | 966 | 7449 | 7.71 |
| OPERATIONAL | 874 | 6753 | 7.73 |
| PASSENGER | 602 | 4428 | 7.36 |
| WEATHER | 515 | 4060 | 7.88 |
| TRACK | 499 | 3650 | 7.31 |
| SEC | 406 | 3113 | 7.67 |

![Total delay minutes by cause](docs/chart_delays_by_cause.png)

Peak hours (7–8, 16–18) carry **2,157 of 4,951 incidents (43.6%)** — the rush-hour concentration the Gold `peak_pattern` table is built to expose:

![Delay incidents by hour of day](docs/chart_peak_pattern.png)

## Skills demonstrated

- **PySpark** DataFrame/SQL transformations and **Delta Lake** layered storage with partitioning
- **Medallion architecture** with explicit layer contracts and lineage
- **Data-quality engineering**: validation rules, natural-key dedup, fail-fast gates
- **Orchestration design**: Airflow DAG semantics — idempotency, backfill safety, retry policy, hard gates
- **Incremental processing** patterns: partition-scoped writes, deterministic overwrites
- **Testing**: pytest over every transform, aggregation conservation, and the DQ gate

## Verification note

Unit tests (6/6) and the local end-to-end demo were run and pass in this repo's build environment via the pandas twin. `pipeline_spark.py` and the Airflow DAG are kept rule-identical to the tested code and are syntax-verified; they were not executed in the build sandbox (no JVM / no Airflow scheduler there) — run them on Databricks, a Spark 3.x + delta-spark setup, or any Airflow 2.x scheduler.

## Author

**Ali Ahmadi** — Data Engineer, Toronto · Python · PySpark · Databricks · Delta Lake · Snowflake · AWS · Airflow
