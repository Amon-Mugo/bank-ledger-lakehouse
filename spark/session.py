# used as a centralized configuration Settings for Apache Iceberg and Apache Spark
# also builds and sql commands and Hadoop used for local testings
import os
from pathlib import Path
from pyspark.sql import SparkSession

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"
# used configure apache iceberg spark runtime jar be compatible with spark,iceberg and scala version
ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
# configuration settings to run sql commands
CATALOG_NAME = "lakehouse"
GLUE_CATALOG_IMPL = "org.apache.iceberg.aws.glue.GlueCatalog"
# specifies the aws glue catalog
S3_FILE_IO = "org.apache.iceberg.aws.s3.S3FileIO"
# used to read and write meata data into amazon s3

DEFAULT_WAREHOUSE = Path(
    "data/warehouse"
)  # where iceberg tables and metadata will live


# checks warehouse path
def _resolve_warehouse(warehouse: str | None) -> str:
    if warehouse:
        return warehouse

    return os.environ.get("LAKEHOUSE_WAREHOUSE", str(DEFAULT_WAREHOUSE.resolve()))


# s3 warehouse uses the glue catalog, a local path uses the hadoop catalog
def _configure_catalog(
    builder: SparkSession.Builder, catalog: str, warehouse: str
) -> SparkSession.Builder:
    # catalog example is spark.sql.catalog.lakehouse
    # warehouse is the url path or warehouse location
    if warehouse.startswith("s3://"):
        return (
            builder.config(f"{catalog}.catalog-impl", GLUE_CATALOG_IMPL)
            # used to tell spark.catalog.lakehouse.catalog-impl to use GLURE_CATALOG_IMPL to
            #  store data in AWS glue
            .config(f"{catalog}.io-impl", S3_FILE_IO)
            # tells icberg to read and write metadata file directly on s3
            .config(f"{catalog}.warehouse", warehouse)
            # used to know the location of the table is in catalog
        )
    return (
        builder.config("spark.jars.packages", ICEBERG_PACKAGE)
        # attaches the iceberg spark packages and adds ICEBERG_PACKAGE so spaek.downloads and
        # loads iceberg runtime dependency
        .config(f"{catalog}.type", "hadoop")
        # file management system
        .config(f"{catalog}.warehouse", warehouse)
    )


# create sparksession with an iceberg hadoop called lakehouse
def build_spark_session(
    app_name: str, warehouse: str | None = None, master: str | None = "local[*]"
) -> SparkSession:

    catalog = f"spark.sql.catalog.{CATALOG_NAME}"
    builder = SparkSession.builder.appName(app_name)
    resolved_warehouse = _resolve_warehouse(warehouse)
    # on emr the cluster sets the master, so only set it for local runs
    if master and not resolved_warehouse.startswith("s3://"):
        builder = builder.master(master)
    builder = _configure_catalog(builder, catalog, resolved_warehouse)
    return (
        builder.config("spark.sql.extensions", ICEBERG_EXTENSIONS)
        # Set up register iceberg sql extensions
        .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
        # iceberg to use spark catalog
        .config("spark.sql.session.timeZone", "UTC")
        # used to use one unified timezone
        .getOrCreate()
    )
