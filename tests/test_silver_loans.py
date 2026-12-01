"""Reconcile the silver loans job against the defects manifest and validate its SCD2 history."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from jobs.silver_loans import KEY_COLUMN, SILVER_TABLE, SOURCE_NAME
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


def test_each_loan_has_exactly_one_current_version(spark: SparkSession) -> None:
    current_counts = (
        spark.table(SILVER_TABLE)
        .groupBy(KEY_COLUMN)
        .agg(F.sum(F.col("is_current").cast("int")).alias("current_versions"))
    )
    broken = current_counts.filter(F.col("current_versions") != 1)
    assert broken.count() == 0, broken.limit(10).collect()


def test_is_current_agrees_with_open_effective_to(spark: SparkSession) -> None:
    inconsistent = spark.table(SILVER_TABLE).filter(
        F.col("is_current") != F.col("effective_to").isNull()
    )
    assert inconsistent.count() == 0


def test_version_windows_chain_without_gaps_or_overlaps(spark: SparkSession) -> None:
    window = Window.partitionBy(KEY_COLUMN).orderBy("effective_from")
    chained = spark.table(SILVER_TABLE).withColumn(
        "next_effective_from", F.lead("effective_from").over(window)
    )
    broken = chained.filter(
        F.col("next_effective_from").isNotNull()
        & (F.col("effective_to") != F.col("next_effective_from"))
    )
    assert broken.count() == 0, (
        broken.select(
            KEY_COLUMN, "effective_from", "effective_to", "next_effective_from"
        )
        .limit(10)
        .collect()
    )


def test_test_records_never_reach_silver(spark: SparkSession) -> None:
    test_records = spark.table(QUARANTINE_TABLE).filter(
        (F.col("source_table") == SOURCE_NAME)
        & (F.col("reject_reason") == "test_record")
    )
    leaked = _distinct_values(test_records, "entity_key") & _distinct_values(
        spark.table(SILVER_TABLE), KEY_COLUMN
    )
    assert not leaked, f"test records found in silver: {sorted(leaked)}"


def test_no_rejected_event_becomes_a_version(spark: SparkSession) -> None:
    rejected_events = (
        spark.table(QUARANTINE_TABLE)
        .filter(F.col("source_table") == SOURCE_NAME)
        .select(F.col("entity_key").alias(KEY_COLUMN), "dt")
    )
    version_events = spark.table(SILVER_TABLE).select(
        KEY_COLUMN, F.col("source_dt").cast("string").alias("dt")
    )
    leaked = rejected_events.join(version_events, [KEY_COLUMN, "dt"], "left_semi")
    assert leaked.count() == 0, leaked.limit(10).collect()
