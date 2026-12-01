"""Reconcile the silver customers job against the defects manifest."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.silver_customers import (
    KEY_COLUMNS,
    REQUIRED_TEXT_COLUMNS,
    SILVER_TABLE,
    SOURCE_NAME,
    TEST_KEY_PREFIX,
)
from spark.quarantine import QUARANTINE_TABLE

REJECTING_FIELDS = (*REQUIRED_TEXT_COLUMNS, "dob", "created_at")


def _distinct_values(frame: DataFrame, column: str) -> set[str]:
    return {row[column] for row in frame.select(column).distinct().collect()}


def _manifest_for_customers(manifest: DataFrame) -> DataFrame:
    return manifest.filter(F.col("table") == SOURCE_NAME)


def _manifest_reject_keys(manifest: DataFrame) -> set[str]:
    rejecting = (F.col("defect_type") == "test_record") | (
        (F.col("defect_type") == "null_required")
        & F.col("field").isin(*REJECTING_FIELDS)
    )
    return _distinct_values(
        _manifest_for_customers(manifest).filter(rejecting), "entity_key"
    )


def _manifest_optional_null_keys(manifest: DataFrame) -> set[str]:
    optional_nulls = (F.col("defect_type") == "null_required") & ~F.col("field").isin(
        *REJECTING_FIELDS
    )
    return _distinct_values(
        _manifest_for_customers(manifest).filter(optional_nulls), "entity_key"
    )


def _quarantined(spark: SparkSession) -> DataFrame:
    return spark.table(QUARANTINE_TABLE).filter(F.col("source_table") == SOURCE_NAME)


def test_quarantine_matches_manifest_rejects(
    spark: SparkSession, manifest: DataFrame
) -> None:
    expected = _manifest_reject_keys(manifest)
    actual = _distinct_values(_quarantined(spark), "entity_key")
    assert (
        actual == expected
    ), f"missing={sorted(expected - actual)} unexpected={sorted(actual - expected)}"


def test_optional_field_nulls_do_not_reject_the_row(
    spark: SparkSession, manifest: DataFrame
) -> None:
    survivors = _manifest_optional_null_keys(manifest) - _manifest_reject_keys(manifest)
    missing = survivors - _distinct_values(spark.table(SILVER_TABLE), KEY_COLUMNS)
    assert (
        not missing
    ), f"rows with only optional-field nulls missing from silver: {sorted(missing)}"


def test_test_records_never_reach_silver(spark: SparkSession) -> None:
    leaked = spark.table(SILVER_TABLE).filter(
        F.col(KEY_COLUMNS).startswith(TEST_KEY_PREFIX)
    )
    assert leaked.count() == 0, leaked.select(KEY_COLUMNS).limit(10).collect()


def test_no_rejected_event_becomes_a_silver_row(spark: SparkSession) -> None:
    rejected_events = _quarantined(spark).select(
        F.col("entity_key").alias(KEY_COLUMNS), "dt"
    )
    silver_events = spark.table(SILVER_TABLE).select(
        KEY_COLUMNS, F.col("source_dt").cast("string").alias("dt")
    )
    leaked = rejected_events.join(silver_events, [KEY_COLUMNS, "dt"], "left_semi")
    assert leaked.count() == 0, leaked.limit(10).collect()


def test_silver_keys_are_unique(spark: SparkSession) -> None:
    silver = spark.table(SILVER_TABLE)
    assert silver.count() == silver.select(KEY_COLUMNS).distinct().count()
