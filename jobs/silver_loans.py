# used for loans trnascations table for silver tables

import argparse
import logging
from pyspark.sql import DataFrame, SparkSession, Window, Column
from pyspark.sql import functions as F
from spark.cleaning import (
    split_valid_and_rejected,
    RejectRule,
    _parse_timestamp,
    _clean_text,
    _is_missing,
)
from spark.quarantine import write_quarantine
from spark.session import CATALOG_NAME, build_spark_session

SILVER_NAMESPACE = f"{CATALOG_NAME}.silver"
logger = logging.getLogger("silver_loans")

SOURCE_NAME = "loans"
KEY_COLUMN = "loan_id"
BRONZE_TABLE = f"{CATALOG_NAME}.bronze.{SOURCE_NAME}"
SILVER_TABLE = f"{SILVER_NAMESPACE}.{SOURCE_NAME}"
ACCOUNTS_TABLE = f"{SILVER_NAMESPACE}.accounts"
CUSTOMERS_TABLE = f"{SILVER_NAMESPACE}.customers"
BATCH_VIEW = "loan_version_batch"
TEST_KEY_PREFIX = (
    "LNTEST"  # Dummy rows injected by the generator carry this loan_id prefix
)
VALID_OPS = ("I", "U")  # Loans CDC only inserts and updates
RATE_COLUMN = (
    "_rate"  # Helper column holding rate, or interest_rate after the source rename
)
KNOWN_KEY_COLUMNS = (
    "_known_account_id",
    "_known_customer_id",
)  # Helper columns from the foreign key lookups
HELPER_COLUMNS = (RATE_COLUMN, *KNOWN_KEY_COLUMNS)
REQUIRED_COLUMNS = (
    "customer_id",
    "account_id",
    "principal",
    "tenor_months",
    "disbursed_at",
    "status",
)  # Rows missing any of these are rejected
MONEY_TYPE = "decimal(18,2)"
RATE_TYPE = "decimal(8,4)"


# used for cli commands
def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="used to load bronze loan trasaction tables into silver iceberg table"
    )
    parser.add_argument("--warehouse", default=None)
    return parser.parse_args()


def _ensure_silver_table(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_NAMESPACE}")
    spark.sql(f"""
               CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
               (
                   loan_id        STRING,
                    customer_id    STRING,
                    account_id     STRING,
                    principal      DECIMAL(18, 2),
                    interest_rate  DECIMAL(8, 4),
                    tenor_months   INT,
                    disbursed_at   TIMESTAMP,
                    status         STRING,
                    days_past_due  INT,
                    outstanding    DECIMAL(18, 2),
                    effective_from TIMESTAMP,
                    effective_to   TIMESTAMP,
                    is_current     BOOLEAN,
                    source_dt      DATE,
                    _ingested_at   TIMESTAMP
                )
                USING iceberg
                """)


# Parses numeric strings such as "1,234.50" into the given decimal or int type; unparseable values become NULL
def _parse_number(column_name: str, data_type: str) -> Column:
    return F.expr(
        f"try_cast(regexp_replace(trim(`{column_name}`), ',', '') AS {data_type})"
    )


# due to schema evolution earlier data used column name rate while later data renamed it to intrest_rate both into _rate
def _with_rate(bronze: DataFrame) -> DataFrame:
    for column in ("rate", "interest_rate"):
        if column not in bronze.columns:
            bronze = bronze.withColumn(column, F.lit(None).cast("string"))
    return bronze.withColumn(
        RATE_COLUMN,
        F.coalesce(
            F.when(~_is_missing("rate"), F.trim(F.col("rate"))),
            F.when(~_is_missing("interest_rate"), F.trim(F.col("interest_rate"))),
        ),
    )


# used to join the foreign keys
def _flag_known_keys(spark: SparkSession, df: DataFrame) -> DataFrame:
    accounts = (
        spark.table(ACCOUNTS_TABLE)
        .select(F.col("account_id").alias("_known_account_id"))
        .distinct()
    )
    customers = (
        spark.table(CUSTOMERS_TABLE)
        .select(F.col("customer_id").alias("_known_customer_id"))
        .distinct()
    )

    return df.join(
        F.broadcast(accounts),
        F.trim(F.col("account_id")) == F.col("_known_account_id"),
        "left",
    ).join(
        F.broadcast(customers),
        F.trim(F.col("customer_id")) == F.col("_known_customer_id"),
        "left",
    )


def _loan_rules() -> list[RejectRule]:
    return [
        RejectRule(
            "test_record",
            F.upper(F.trim(F.col(KEY_COLUMN))).startswith(TEST_KEY_PREFIX),
        ),
        RejectRule(f"_missing_{KEY_COLUMN}", _is_missing(KEY_COLUMN)),
        RejectRule(
            "invalid_op",
            F.coalesce(~F.upper(F.trim(F.col("op"))).isin(*VALID_OPS), F.lit(True)),
        ),
        RejectRule("invalid_change_ts", _parse_timestamp("change_ts").isNull()),
        *[
            RejectRule(f"_missing_{column}", _is_missing(column))
            for column in REQUIRED_COLUMNS
        ],
        RejectRule("_missing_rate", _is_missing(RATE_COLUMN)),
        RejectRule("invalid_disbursed_at", _parse_timestamp("disbursed_at").isNull()),
        RejectRule(
            "invalid_principal", _parse_number("principal", MONEY_TYPE).isNull()
        ),
        RejectRule(
            "nonpositive_principal", _parse_number("principal", MONEY_TYPE) <= 0
        ),
        RejectRule("invalid_rate", _parse_number(RATE_COLUMN, RATE_TYPE).isNull()),
        RejectRule("orphan_account_id", F.col("_known_account_id").isNull()),
        RejectRule("orphan_customer_id", F.col("_known_customer_id").isNull()),
    ]


def _clean_events(valid: DataFrame) -> DataFrame:
    return valid.select(
        F.trim(F.col(KEY_COLUMN)).alias("loan_id"),
        F.upper(F.trim(F.col("op"))).alias("op"),
        _clean_text("customer_id").alias("customer_id"),
        _clean_text("account_id").alias("account_id"),
        _parse_number("principal", MONEY_TYPE).alias("principal"),
        _parse_number(RATE_COLUMN, RATE_TYPE).alias("interest_rate"),
        _parse_number("tenor_months", "int").alias("tenor_months"),
        _parse_timestamp("disbursed_at").alias("disbursed_at"),
        F.lower(_clean_text("status")).alias("status"),
        _parse_number("days_past_due", "int").alias("days_past_due"),
        _parse_number("outstanding", MONEY_TYPE).alias("outstanding"),
        _parse_timestamp("change_ts").alias("change_ts"),
        F.col("dt").cast("date").alias("source_dt"),
        F.col("_ingested_at"),
    )


# Drops exact duplicate change events, keeping the most recently ingested copy
def _deduplicate_events(events: DataFrame) -> DataFrame:
    latest_first = Window.partitionBy(KEY_COLUMN, "change_ts", "op").orderBy(
        F.col("_ingested_at").desc(), F.col("source_dt").desc()
    )

    return (
        events.withColumn("_rank", F.row_number().over(latest_first))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


# Orders each loan's events by change_ts and turns them into versions with validity ranges
def _build_versions(events: DataFrame) -> DataFrame:
    chronological = Window.partitionBy(KEY_COLUMN).orderBy("change_ts", "_ingested_at")
    next_change = F.lead("change_ts").over(chronological)
    return events.select(
        F.col(KEY_COLUMN),
        F.col("customer_id"),
        F.col("account_id"),
        F.col("principal"),
        F.col("interest_rate"),
        F.col("tenor_months"),
        F.col("disbursed_at"),
        F.col("status"),
        F.col("days_past_due"),
        F.col("outstanding"),
        F.col("change_ts").alias("effective_from"),
        next_change.alias("effective_to"),
        next_change.isNull().alias("is_current"),
        F.col("source_dt"),
        F.col("_ingested_at"),
    )


# Merges versions on (loan_id, effective_from); an existing version is updated and a new one inserted
def _merge_versions(spark: SparkSession, versions: DataFrame) -> None:
    versions.createOrReplaceTempView(BATCH_VIEW)
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING {BATCH_VIEW} AS source
        ON target.{KEY_COLUMN}=source.{KEY_COLUMN}  AND target.effective_from=source.effective_from
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """)


def load_loans(spark: SparkSession) -> None:
    _ensure_silver_table(spark)
    bronze = spark.table(BRONZE_TABLE)
    tagged = _flag_known_keys(spark, _with_rate(bronze))
    valid, rejected = split_valid_and_rejected(tagged, _loan_rules())
    write_quarantine(spark, rejected.drop(*HELPER_COLUMNS), SOURCE_NAME, KEY_COLUMN)
    cleaned = _clean_events(valid)
    events = _deduplicate_events(cleaned)
    _merge_versions(spark, _build_versions(events))
    silver = spark.table(SILVER_TABLE)
    logger.info(
        "Silver %s: bronze=%d, rejected=%d, duplicates_dropped=%d, versions=%d, current=%d",
        SOURCE_NAME,
        bronze.count(),
        rejected.count(),
        cleaned.count() - events.count(),
        silver.count(),
        silver.filter("is_current").count(),
    )


# CLI entrypoint
def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    args = _parse_args()
    spark = build_spark_session("silver_loans", warehouse=args.warehouse)
    spark.sparkContext.setLogLevel("WARN")
    try:
        load_loans(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
