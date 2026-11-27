"""PySpark + Delta Lake medallion pipeline (the production-pattern version).

Implements the same business rules as `transforms.py` with Spark SQL /
DataFrame APIs and Delta Lake storage:

    Bronze  raw CSV landed as-is into a Delta table (schema-on-read kept raw)
    Silver  cleaned, typed, deduplicated (dropDuplicates on event_id),
            partitioned by event_date, written with Delta `merge` semantics
            in mind: re-running a batch is idempotent because Silver is
            rebuilt from Bronze with deterministic dedup, and Gold is a
            full overwrite of pure aggregations.
    Gold    delays by route / station / cause + peak-hour pattern tables

Run on Databricks or any Spark 3.x + delta-spark environment:

    spark-submit src/pipeline_spark.py \
        --source data/raw/events.csv --base-path data/lakehouse

The build sandbox for this repo has no JVM, so this file is verified by
inspection and by the pandas twin in `transforms.py`, whose unit tests run
in CI. The rules are intentionally kept identical between the two.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

VALID_CAUSES = ["MECH", "SIG", "TRACK", "SEC", "WEATHER", "OPERATIONAL", "PASSENGER"]
PEAK_HOURS = [7, 8, 16, 17, 18]
MAX_PLAUSIBLE_DELAY = 240


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("toronto-transit-delay-lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def bronze(spark: SparkSession, source_csv: str, bronze_path: str) -> None:
    """Land raw events untouched (all columns as strings) into Delta."""
    raw = (
        spark.read.option("header", True)
        .csv(source_csv)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    raw.write.format("delta").mode("overwrite").save(bronze_path)


def silver(bronze_path: str, silver_path: str):
    spark = SparkSession.getActiveSession()
    df = spark.read.format("delta").load(bronze_path)

    cleaned = (
        df.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        .withColumn("cause_code", F.upper(F.trim("cause_code")))
        .withColumn("route", F.trim("route"))
        .withColumn("station", F.trim("station"))
        .withColumn("delay_minutes", F.col("delay_minutes").cast("int"))
        .filter(F.col("event_timestamp").isNotNull())
        .filter(F.col("cause_code").isin(VALID_CAUSES))
        .filter((F.col("route") != "") & (F.col("station") != ""))
        .filter(F.col("delay_minutes").between(0, MAX_PLAUSIBLE_DELAY))
        # Retry-safe dedup: one row per event_id.
        .dropDuplicates(["event_id"])
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("event_hour", F.hour("event_timestamp"))
        .withColumn("is_peak_hour", F.col("event_hour").isin(PEAK_HOURS))
        .withColumn(
            "delay_band",
            F.when(F.col("delay_minutes") <= 5, "<=5")
            .when(F.col("delay_minutes") <= 10, "6-10")
            .when(F.col("delay_minutes") <= 20, "11-20")
            .otherwise(">20"),
        )
    )

    # Data-quality gate: fail the job rather than publish bad Silver data.
    assert cleaned.count() > 0, "DQ failed: silver is empty"
    assert cleaned.filter(F.col("event_id").isNull()).count() == 0, (
        "DQ failed: null event_id in silver"
    )

    (
        cleaned.write.format("delta")
        .mode("overwrite")
        .partitionBy("event_date")
        .save(silver_path)
    )
    return cleaned


def gold(silver_df, base_path: str) -> None:
    def agg(keys):
        return (
            silver_df.groupBy(*keys)
            .agg(
                F.count("event_id").alias("incidents"),
                F.sum("delay_minutes").alias("total_delay_minutes"),
                F.round(F.avg("delay_minutes"), 2).alias("avg_delay_minutes"),
                F.max("delay_minutes").alias("max_delay_minutes"),
            )
            .orderBy(F.desc("total_delay_minutes"))
        )

    agg(["route"]).write.format("delta").mode("overwrite").save(f"{base_path}/gold/by_route")
    agg(["route", "station"]).write.format("delta").mode("overwrite").save(f"{base_path}/gold/by_station")
    agg(["cause_code"]).write.format("delta").mode("overwrite").save(f"{base_path}/gold/by_cause")
    agg(["event_hour", "is_peak_hour"]).write.format("delta").mode("overwrite").save(
        f"{base_path}/gold/peak_pattern"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default="data/raw/events.csv")
    parser.add_argument("--base-path", default="data/lakehouse")
    args = parser.parse_args()

    spark = build_spark()
    bronze(spark, args.source, f"{args.base_path}/bronze/events")
    silver_df = silver(f"{args.base_path}/bronze/events", f"{args.base_path}/silver/events")
    gold(silver_df, args.base_path)
    print("Lakehouse build complete.")


if __name__ == "__main__":
    main()
