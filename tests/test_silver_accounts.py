"""Reconcile the silver accounts job against the defects manifest and validate its SCD2 history."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from jobs.silver_accounts import CUSTOMER_TABLE, KEY_COLUMN, SILVER_TABLE, SOURCE_NAME
from spark.quarantine import QUARANTINE_TABLE

REJECT_DEFECT_TYPES = ("null_required", "orphan_fk", "test_record")
CASCADE_REJECT_REASON = "orphan_customer_id"
BRANCH_REJECT_REASON = "orphan_branch_code"
BRANCH_TABLE = "lakehouse.silver.branches"
CASCADE_REJECT_REASONS = (CASCADE_REJECT_REASON, BRANCH_REJECT_REASON)


def _distinct_values(frame: DataFrame, column: str) -> set[str]:
    return {row[column] for row in frame.select(column).distinct().collect()}


def _manifest_reject_keys(manifest: DataFrame) -> set[str]:
    rejects = manifest.filter(
        (F.col("table") == SOURCE_NAME)
        & F.col("defect_type").isin(*REJECT_DEFECT_TYPES)
    )
    return _distinct_values(rejects, "entity_key")


def _quarantine_for(spark: SparkSession, source_table: str) -> DataFrame:
    return spark.table(QUARANTINE_TABLE).filter(F.col("source_table") == source_table)


def test_every_manifest_reject_is_quarantined(
    spark: SparkSession, manifest: DataFrame
) -> None:
    missing = _manifest_reject_keys(manifest) - _distinct_values(
        _quarantine_for(spark, SOURCE_NAME), "entity_key"
    )
    assert not missing, f"manifest rejects missing from quarantine: {sorted(missing)}"


def test_extra_quarantined_keys_are_cascades(
    spark: SparkSession, manifest: DataFrame
) -> None:
    extra_keys = _distinct_values(
        _quarantine_for(spark, SOURCE_NAME), "entity_key"
    ) - _manifest_reject_keys(manifest)
    extras = _quarantine_for(spark, SOURCE_NAME).filter(
        F.col("entity_key").isin(*extra_keys)
    )
    wrong_reason = extras.filter(~F.col("reject_reason").isin(*CASCADE_REJECT_REASONS))
    assert wrong_reason.count() == 0, (
        wrong_reason.select("entity_key", "reject_reason").limit(10).collect()
    )

    extra_customers = (
        extras.filter(F.col("reject_reason") == CASCADE_REJECT_REASON)
        .select(F.get_json_object("raw_record", "$.customer_id").alias("customer_id"))
        .distinct()
    )
    rejected_customers = (
        _quarantine_for(spark, "customers")
        .select(F.col("entity_key").alias("customer_id"))
        .distinct()
    )
    silver_customers = spark.table(CUSTOMER_TABLE).select("customer_id").distinct()
    unexplained = extra_customers.join(rejected_customers, "customer_id", "left_anti")
    leaked = extra_customers.join(silver_customers, "customer_id", "left_semi")
    assert unexplained.count() == 0, unexplained.limit(10).collect()
    assert leaked.count() == 0, leaked.limit(10).collect()
    extra_branches = (
        extras.filter(F.col("reject_reason") == BRANCH_REJECT_REASON)
        .select(F.get_json_object("raw_record", "$.branch_code").alias("branch_code"))
        .distinct()
    )
    silver_branches = spark.table(BRANCH_TABLE).select("branch_code").distinct()
    leaked_branches = extra_branches.join(silver_branches, "branch_code", "left_semi")
    assert leaked_branches.count() == 0, leaked_branches.limit(10).collect()


def test_test_records_never_reach_silver(spark: SparkSession) -> None:
    test_records = _quarantine_for(spark, SOURCE_NAME).filter(
        F.col("reject_reason") == "test_record"
    )
    leaked = _distinct_values(test_records, "entity_key") & _distinct_values(
        spark.table(SILVER_TABLE), KEY_COLUMN
    )
    assert not leaked, f"test records found in silver: {sorted(leaked)}"


def test_no_rejected_event_becomes_a_version(spark: SparkSession) -> None:
    rejected_events = _quarantine_for(spark, SOURCE_NAME).select(
        F.col("entity_key").alias(KEY_COLUMN), "dt"
    )
    version_events = spark.table(SILVER_TABLE).select(
        KEY_COLUMN, F.col("source_dt").cast("string").alias("dt")
    )
    leaked = rejected_events.join(version_events, [KEY_COLUMN, "dt"], "left_semi")
    assert leaked.count() == 0, leaked.limit(10).collect()


def test_each_account_has_exactly_one_current_version(spark: SparkSession) -> None:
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
