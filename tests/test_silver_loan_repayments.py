"""Reconcile the silver loan_repayments job against the defects manifest."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.silver_loan_repayments import KEY_COLUMN, SILVER_TABLE, SOURCE_NAME
from spark.quarantine import QUARANTINE_TABLE

REJECT_DEFECT_TYPES = (
    "null_required",
    "orphan_fk",
    "nonpositive_amount",
    "test_record",
)


def _distinct_values(frame: DataFrame, column: str) -> set[str]:
    return {row[column] for row in frame.select(column).distinct().collect()}


def _manifest_reject_keys(manifest: DataFrame) -> set[str]:
    rejects = manifest.filter(
        (F.col("table") == SOURCE_NAME)
        & F.col("defect_type").isin(*REJECT_DEFECT_TYPES)
    )
    return _distinct_values(rejects, "entity_key")


def _quarantined_keys(spark: SparkSession) -> set[str]:
    quarantined = spark.table(QUARANTINE_TABLE).filter(
        F.col("source_table") == SOURCE_NAME
    )
    return _distinct_values(quarantined, "entity_key")


def test_quarantine_matches_manifest_rejects(
    spark: SparkSession, manifest: DataFrame
) -> None:
    expected = _manifest_reject_keys(manifest)
    actual = _quarantined_keys(spark)
    assert (
        actual == expected
    ), f"missing={sorted(expected - actual)} unexpected={sorted(actual - expected)}"


def test_no_quarantined_key_reaches_silver(spark: SparkSession) -> None:
    silver_keys = _distinct_values(spark.table(SILVER_TABLE), KEY_COLUMN)
    leaked = _quarantined_keys(spark) & silver_keys
    assert not leaked, f"quarantined keys found in silver: {sorted(leaked)}"


def test_silver_keys_are_unique(spark: SparkSession) -> None:
    silver = spark.table(SILVER_TABLE)
    assert silver.count() == silver.select(KEY_COLUMN).distinct().count()
