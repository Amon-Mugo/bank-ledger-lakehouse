# Demonstrates read-only Apache Iceberg time travel on lakehouse.silver.branches using real snapshot history.
# Reads the table at every snapshot, logs row counts per snapshot, and diffs the oldest and newest snapshots.

import logging

from pyspark.sql import DataFrame, Row, SparkSession

from spark.session import build_spark_session

logger = logging.getLogger("demo_time_travel")

TABLE = "lakehouse.silver.branches"
KEY_COLUMN = "branch_code"


# Queries Iceberg's .snapshots metadata table in chronological commit order.
def _list_snapshots(spark: SparkSession) -> list[Row]:
    return spark.sql(
        f"SELECT snapshot_id, committed_at, operation FROM {TABLE}.snapshots ORDER BY committed_at"
    ).collect()


# Reads the table as a DataFrame at a specific historical snapshot ID.
def _read_at(spark: SparkSession, snapshot_id: int) -> DataFrame:
    return spark.sql(f"SELECT * FROM {TABLE} VERSION AS OF {snapshot_id}")


# Logs the row count and metadata for each snapshot in chronological order.
def _log_row_counts(spark: SparkSession, snapshots: list[Row]) -> None:
    for snapshot in snapshots:
        row_count = _read_at(spark, snapshot.snapshot_id).count()

        logger.info(
            "snapshot=%s committed_at=%s operation=%s rows=%d",
            snapshot.snapshot_id,
            snapshot.committed_at,
            snapshot.operation,
            row_count,
        )


# Prints rows added or removed between two snapshots based on KEY_COLUMN (branch_code).
def _show_difference(older: DataFrame, newer: DataFrame) -> None:
    logger.info("Rows present in the first snapshot but gone from the latest:")
    # Returns rows in `older` that have no matching branch_code in `newer` (removed/deleted rows).
    older.join(newer, KEY_COLUMN, "left_anti").show(truncate=False)

    logger.info("Rows present in the latest snapshot but absent from the first:")
    # Returns rows in `newer` that have no matching branch_code in `older` (added rows).
    newer.join(older, KEY_COLUMN, "left_anti").show(truncate=False)


# Runs the time-travel row count check and snapshot diff end-to-end.
def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    spark = build_spark_session("demo_time_travel")
    snapshots = _list_snapshots(spark)
    if len(snapshots) < 2:
        raise SystemExit(f"{TABLE} needs at least two snapshots for a time travel demo")
    _log_row_counts(spark, snapshots)
    _show_difference(
        _read_at(spark, snapshots[0].snapshot_id),
        _read_at(spark, snapshots[-1].snapshot_id),
    )
    spark.stop()


if __name__ == "__main__":
    main()
