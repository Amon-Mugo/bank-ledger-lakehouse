"""Reconcile the silver transactions job against the defects manifest."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.silver_transactions import (
    ACCOUNT_TABLE,
    KEY_COLUMN,
    SILVER_TABLE,
    SOURCE_NAME,
    TEST_KEY_PREFIX,
)
from spark.quarantine import QUARANTINE_TABLE

REJECT_DEFECT_TYPES = (
    "null_required",
    "orphan_fk",
    "nonpositive_amount",
    "test_record",
)
CASCADE_REJECT_REASON = "orphan_fk"


def _manifest_reject_keys(manifest: DataFrame) -> DataFrame:
    rejects = manifest.filter(
        (F.col("table") == SOURCE_NAME)
        & F.col("defect_type").isin(*REJECT_DEFECT_TYPES)
    )
    return rejects.select("entity_key").distinct()


def _quarantine_for(spark: SparkSession, source_table: str) -> DataFrame:
    return spark.table(QUARANTINE_TABLE).filter(F.col("source_table") == source_table)


def test_every_manifest_reject_is_quarantined(
    spark: SparkSession, manifest: DataFrame
) -> None:
    quarantined_keys = (
        _quarantine_for(spark, SOURCE_NAME).select("entity_key").distinct()
    )
    missing = _manifest_reject_keys(manifest).join(
        quarantined_keys, "entity_key", "left_anti"
    )
    assert missing.count() == 0, missing.limit(10).collect()


def test_extra_quarantined_rows_are_account_cascades(
    spark: SparkSession, manifest: DataFrame
) -> None:
    extras = _quarantine_for(spark, SOURCE_NAME).join(
        _manifest_reject_keys(manifest), "entity_key", "left_anti"
    )
    wrong_reason = extras.filter(F.col("reject_reason") != CASCADE_REJECT_REASON)
    assert wrong_reason.count() == 0, (
        wrong_reason.select("entity_key", "reject_reason").limit(10).collect()
    )

    extra_accounts = extras.select(
        F.get_json_object("raw_record", "$.account_id").alias("account_id")
    ).distinct()
    rejected_accounts = (
        _quarantine_for(spark, "accounts")
        .select(F.col("entity_key").alias("account_id"))
        .distinct()
    )
    silver_accounts = spark.table(ACCOUNT_TABLE).select("account_id").distinct()
    unexplained = extra_accounts.join(rejected_accounts, "account_id", "left_anti")
    leaked = extra_accounts.join(silver_accounts, "account_id", "left_semi")
    assert unexplained.count() == 0, unexplained.limit(10).collect()
    assert leaked.count() == 0, leaked.limit(10).collect()


def test_test_records_never_reach_silver(spark: SparkSession) -> None:
    leaked = spark.table(SILVER_TABLE).filter(
        F.col(KEY_COLUMN).startswith(TEST_KEY_PREFIX)
    )
    assert leaked.count() == 0, leaked.select(KEY_COLUMN).limit(10).collect()


def test_no_rejected_event_becomes_a_silver_row(spark: SparkSession) -> None:
    rejected_events = _quarantine_for(spark, SOURCE_NAME).select(
        F.col("entity_key").alias(KEY_COLUMN), "dt"
    )
    silver_events = spark.table(SILVER_TABLE).select(
        KEY_COLUMN, F.col("source_dt").cast("string").alias("dt")
    )
    leaked = rejected_events.join(silver_events, [KEY_COLUMN, "dt"], "left_semi")
    assert leaked.count() == 0, leaked.limit(10).collect()


def test_silver_keys_are_unique(spark: SparkSession) -> None:
    silver = spark.table(SILVER_TABLE)
    assert silver.count() == silver.select(KEY_COLUMN).distinct().count()
