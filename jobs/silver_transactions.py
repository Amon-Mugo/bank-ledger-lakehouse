# used to build silver tables for transactions tables only
import argparse
import logging
from pyspark.sql import DataFrame, SparkSession, Window, Column
from pyspark.sql import functions as F
from spark.session import build_spark_session, CATALOG_NAME
from spark.cleaning import (
    RejectRule,
    _clean_text,
    _is_missing,
    _parse_timestamp,
    split_valid_and_rejected,
)
from spark.quarantine import write_quarantine

logger = logging.getLogger("silver_transactions")
SOURCE_NAME = "transactions"
KEY_COLUMN = "txn_id"
BRONZE_TABLE = f"{CATALOG_NAME}.bronze.{SOURCE_NAME}"
ACCOUNT_TABLE = f"{CATALOG_NAME}.silver.accounts"
SILVER_NAMESPACE = f"{CATALOG_NAME}.silver"
SILVER_TABLE = f"{SILVER_NAMESPACE}.{SOURCE_NAME}"
BATCH_VIEW = "transactions_batch"
TEST_KEY_PREFIX = (
    "TXNTEST"  # Dummy rows injected by the generator carry this txn_id prefix
)
KNOWN_ACCOUNT_COLUMN = "_known_account_id"  # forign key is account_id

REQUIRED_COLUMNS = (
    "account_id",
    "txn_ts",
    "amount",
    "currency",
    "direction",
    "channel",
    "txn_type",
    "status",
)  # Rows missing any of these are rejected
CURRENCY_ALIASES = {"KSH": "KES"}  # Source variant mapped to the ISO code


# used for cli commands
def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Loads bronze transactions into silver Iceberg table"
    )
    parser.add_argument("--warehouse", default=None)
    return parser.parse_args()


# used to build the silver iceberg table
def _silver_ensure_table(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_NAMESPACE}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
        (
          txn_id        STRING,
          account_id    STRING,
          txn_ts        TIMESTAMP,
          amount        DECIMAL(18, 2),
          currency      STRING,
          direction     STRING,
          channel       STRING,
          txn_type      STRING,
          counterparty  STRING,
          balance_after DECIMAL(18, 2),
          status        STRING,
          reference     STRING,
          source_dt     DATE,
          _ingested_at  TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(txn_ts))
        """)


# Parses money strings such as "1,234.50" into DECIMAL(18,2); unparseable values become NULL
def _parse_money(column_name: str) -> Column:
    return F.expr(
        f"try_cast(regexp_replace(trim(`{column_name}`), ',', '') AS DECIMAL(18, 2))"
    )


# used for upper currecy codes maps know varraints such as KSH to KES
def _normalize_currency(column_name: str) -> Column:
    code = F.upper(_clean_text(column_name))
    mapping = F.create_map(
        *[F.lit(x) for pair in CURRENCY_ALIASES.items() for x in pair]
    )
    # used F.create_map due to turns the dictionary's key-value pairs of CURRENCY_ALIAS into a Spark Column
    return F.coalesce(mapping[code], code)


# Flags each row with the account it belongs to so orphan transactions can be rejected
def _attach_known_accounts(spark: SparkSession, bronze: DataFrame) -> DataFrame:
    known = (
        spark.table(ACCOUNT_TABLE)
        .select(F.col("account_id").alias(KNOWN_ACCOUNT_COLUMN))
        .distinct()
    )
    return bronze.join(
        F.broadcast(known),
        F.trim(F.col("account_id")) == F.col(KNOWN_ACCOUNT_COLUMN),
        "left",
    )


# data quality
def _transaction_rules() -> list[RejectRule]:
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
        RejectRule("invalid_ts", _parse_timestamp("txn_ts").isNull()),
        RejectRule("invalid_amount", _parse_money("amount").isNull()),
        RejectRule("nonpositive_amount", _parse_money("amount") <= 0),
        RejectRule("orphan_fk", F.col(KNOWN_ACCOUNT_COLUMN).isNull()),
    ]


# Normalises valid bronze rows into the silver typed schema
def _clean_transactions(valid: DataFrame) -> DataFrame:
    return valid.select(
        F.trim(F.col(KEY_COLUMN)).alias("txn_id"),
        F.trim(F.col("account_id")).alias("account_id"),
        _parse_timestamp("txn_ts").alias("txn_ts"),
        _parse_money("amount").alias("amount"),
        _normalize_currency("currency").alias("currency"),
        F.upper(_clean_text("direction")).alias("direction"),
        _clean_text("channel").alias("channel"),
        F.upper(_clean_text("txn_type")).alias("txn_type"),
        F.upper(_clean_text("counterparty")).alias("counterparty"),
        _parse_money("balance_after").alias("balance_after"),
        F.lower(_clean_text("status")).alias("status"),
        _clean_text("reference").alias("reference"),
        F.col("dt").cast("date").alias("source_dt"),
        F.col("_ingested_at"),
    )


# used to keep the latest ingested txn_id
def _latest_per_key(df: DataFrame) -> DataFrame:
    latest_first = Window.partitionBy(KEY_COLUMN).orderBy(
        F.col("_ingested_at").desc(),
        F.col("source_dt").desc(),
        F.col("txn_ts").desc(),
    )
    return (
        df.withColumn("_rank", F.row_number().over(latest_first))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


# used to Inserts unseen transactions; existing IDs are left untouched because ledger rows are immutable
def _merge_into_silver(spark: SparkSession, batch: DataFrame) -> None:
    batch.createOrReplaceTempView(BATCH_VIEW)
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING {BATCH_VIEW} AS source
        ON target.{KEY_COLUMN} = source.{KEY_COLUMN}
        WHEN NOT MATCHED THEN INSERT *
        """)


# used the orchestartion
def load_transactions(spark: SparkSession) -> None:
    _silver_ensure_table(spark)
    bronze = spark.table(BRONZE_TABLE)
    tagged = _attach_known_accounts(spark, bronze)
    valid, rejected = split_valid_and_rejected(tagged, _transaction_rules())
    write_quarantine(
        spark, rejected.drop(KNOWN_ACCOUNT_COLUMN), SOURCE_NAME, KEY_COLUMN
    )
    latest = _latest_per_key(_clean_transactions(valid))
    _merge_into_silver(spark, latest)
    logger.info(
        "Silver %s: bronze=%d, rejected=%d, duplicates_dropped=%d, silver=%d",
        SOURCE_NAME,
        bronze.count(),
        rejected.count(),
        valid.count() - latest.count(),
        spark.table(SILVER_TABLE).count(),
    )


# cli entrypoint
def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    args = _parse_args()
    spark = build_spark_session("silver_transactions", warehouse=args.warehouse)
    spark.sparkContext.setLogLevel("WARN")
    try:
        load_transactions(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
