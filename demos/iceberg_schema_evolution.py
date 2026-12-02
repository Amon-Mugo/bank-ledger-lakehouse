# It lets you see how those Apache Iceberg features behave on the data and schema
# structure of lakehouse.silver.branches, without actually touching lakehouse.silver.branches itself

import logging
from pyspark.sql import SparkSession
from spark.session import build_spark_session

logger = logging.getLogger("demo_schema_evolution")

SOURCE_TABLE = "lakehouse.silver.branches"
DEMO_NAMESPACE = "lakehouse.demos"
DEMO_TABLE = f"{DEMO_NAMESPACE}.branches_schema_evolution"


# create or replace demo copy so script so it can be rerun
def _create_demo_copy(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {DEMO_NAMESPACE}")
    spark.sql(
        f"CREATE OR REPLACE TABLE {DEMO_TABLE} USING iceberg AS SELECT * FROM {SOURCE_TABLE}"
    )


# extracts the newest snapshot of demo
def _latest_snapshot_id(spark: SparkSession) -> int:
    return (
        spark.sql(
            f"SELECT snapshot_id FROM {DEMO_TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
        )
        .first()
        .snapshot_id
    )


# Logs the current column list of the demo table under a label
def _log_schema(spark: SparkSession, label: str) -> None:
    logger.info("%s schema: %s", label, spark.table(DEMO_TABLE).columns)


# Applies metadata-only schema changes: add a nullable column, then rename an existing one.
def _evolve_schema(spark: SparkSession) -> None:
    spark.sql(f"ALTER TABLE {DEMO_TABLE} ADD COLUMN manager_name STRING")
    spark.sql(f"ALTER TABLE {DEMO_TABLE} RENAME COLUMN county TO region")


# Compares the pre-evolution snapshot with the current table to show old rows were not rewritten.
def _show_old_vs_new(spark: SparkSession, snapshot_id: int) -> None:
    logger.info("Snapshot %s (before evolution):", snapshot_id)
    spark.sql(f"SELECT * FROM {DEMO_TABLE} VERSION AS OF {snapshot_id} LIMIT 3").show(
        truncate=False
    )
    logger.info(
        "Current table (after evolution), new column is NULL for existing rows:"
    )
    spark.sql(f"SELECT * FROM {DEMO_TABLE} LIMIT 3").show(truncate=False)


# Runs the schema evolution demo end-to-end on the demo copy.
def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    spark = build_spark_session("demo_schema_evolution")
    _create_demo_copy(spark)
    snapshot_before = _latest_snapshot_id(spark)
    _log_schema(spark, "Before")
    _evolve_schema(spark)
    _log_schema(spark, "After")
    _show_old_vs_new(spark, snapshot_before)
    spark.stop()


if __name__ == "__main__":
    main()
