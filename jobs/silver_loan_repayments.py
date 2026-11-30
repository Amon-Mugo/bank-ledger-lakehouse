# used to build the loan_payment iceberg table

import argparse
import logging
from pyspark.sql import DataFrame, SparkSession, Window, Column
from pyspark.sql import functions as F
from spark.session import CATALOG_NAME, build_spark_session
from spark.quarantine import write_quarantine
from spark.cleaning import (
    split_valid_and_rejected,
    _clean_text,
    _parse_timestamp,
    RejectRule,
    _is_missing,
)

logger = logging.getLogger("silve_loan_payment")
SOURCE_NAME = "loan_repayments"
SILVER_NAMESPACE = f"{CATALOG_NAME}.silver"
BRONZE_TABLE = f"{CATALOG_NAME}.bronze.{SOURCE_NAME}"
SILVER_TABLE = f"{SILVER_NAMESPACE}.{SOURCE_NAME}"
LOANS_TABLE = f"{SILVER_NAMESPACE}.loans"
BATCH_VIEW = "loan_repayment_batch"
TEST_KEY_PREFIX = (
    "RPTEST"  # Dummy rows injected by the generator carry this repayment_id prefix
)
KNOWN_LOAN_COLUMN = "_known_loan_id"  # Helper column from the loan foreign key lookup
REQUIRED_COLUMNS = (
    "loan_id",
    "paid_at",
    "amount",
)  # Rows missing any of these are rejected
MONEY_TYPE = "decimal(18,2)"
KEY_COLUMN = "repayment_id"


# used to build the cli
def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load bronze loan repayments into the silver Iceberg table"
    )
    parser.add_argument("--warehouse", default=None)
    return parser.parse_args()


# used to build the iceberg table
def _ensure_silver_table(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_NAMESPACE}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
        (
        repayment_id STRING,
        loan_id      STRING,
        paid_at      TIMESTAMP,
        amount       DECIMAL(18, 2),
        source_dt    DATE,
        _ingested_at TIMESTAMP
        )
        USING iceberg
        """)


# used to cast proper money into proper data types
def _parse_number(column_name: str, data_type: str) -> Column:
    return F.expr(
        f"try_cast(regexp_replace(trim(`{column_name}`), ',', '') AS {data_type})"
    )


# Flags each repayment whose loan_id exists in silver loans; unmatched rows get a NULL helper column
def _flag_known_loans(spark: SparkSession, df: DataFrame) -> DataFrame:
    loans = (
        spark.table(LOANS_TABLE)
        .select(F.col("loan_id").alias(KNOWN_LOAN_COLUMN))
        .distinct()
    )
    return df.join(
        F.broadcast(loans), F.trim(F.col("loan_id")) == F.col(KNOWN_LOAN_COLUMN), "left"
    )


def _repayment_rules() -> list[RejectRule]:
    return [
        RejectRule(
            "test_record",
            F.upper(F.trim(F.col(KEY_COLUMN))).startswith(TEST_KEY_PREFIX),
        ),
        RejectRule(f"_missing_{KEY_COLUMN}", _is_missing(KEY_COLUMN)),
        *[
            RejectRule(f"_missing_{column}", _is_missing(column))
            for column in REQUIRED_COLUMNS
        ],
        RejectRule("invalid_paid_at", _parse_timestamp("paid_at").isNull()),
        RejectRule("invalid_amount", _parse_number("amount", MONEY_TYPE).isNull()),
        RejectRule("nonpositive_amount", _parse_number("amount", MONEY_TYPE) <= 0),
        RejectRule("orphan_loan_id", F.col(KNOWN_LOAN_COLUMN).isNull()),
    ]


def _clean_repayments(valid: DataFrame) -> DataFrame:
    return valid.select(
        F.trim(F.col(KEY_COLUMN)).alias(KEY_COLUMN),
        _clean_text("loan_id").alias("loan_id"),
        _parse_timestamp("paid_at").alias("paid_at"),
        _parse_number("amount", MONEY_TYPE).alias("amount"),
        F.col("dt").cast("date").alias("source_dt"),
        F.col("_ingested_at"),
    )


def _deduplicate_payments(repayments: DataFrame) -> DataFrame:
    latest_first = Window.partitionBy(KEY_COLUMN).orderBy(
        F.col("_ingested_at").desc(), F.col("source_dt").desc()
    )
    return (
        repayments.withColumn("_rank", F.row_number().over(latest_first))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


# used to ingest the latest one
def _merge_payments(spark: SparkSession, repayments: DataFrame) -> None:
    repayments.createOrReplaceTempView(BATCH_VIEW)
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING {BATCH_VIEW} AS source
        ON target.{KEY_COLUMN} = source.{KEY_COLUMN}
        WHEN NOT MATCHED THEN INSERT *

        """)


def load_loan_repayments(spark: SparkSession) -> None:
    _ensure_silver_table(spark)
    bronze = spark.table(BRONZE_TABLE)
    tagged = _flag_known_loans(spark, bronze)
    valid, rejected = split_valid_and_rejected(tagged, _repayment_rules())
    write_quarantine(spark, rejected.drop(KNOWN_LOAN_COLUMN), SOURCE_NAME, KEY_COLUMN)
    cleaned = _clean_repayments(valid)
    repayments = _deduplicate_payments(cleaned)
    _merge_payments(spark, repayments)
    logger.info(
        "Silver %s: bronze=%d, rejected=%d, duplicates_dropped=%d, silver=%d",
        SOURCE_NAME,
        bronze.count(),
        rejected.count(),
        cleaned.count() - repayments.count(),
        spark.table(SILVER_TABLE).count(),
    )


# CLI entrypoint
def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    args = _parse_args()
    spark = build_spark_session("silver_loan_repayments", warehouse=args.warehouse)
    spark.sparkContext.setLogLevel("WARN")
    try:
        load_loan_repayments(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
