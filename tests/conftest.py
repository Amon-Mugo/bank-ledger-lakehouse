"""Shared pytest fixtures for the silver layer integration tests."""

from collections.abc import Iterator

import pytest
from pyspark.sql import DataFrame, SparkSession

from spark.session import build_spark_session

MANIFEST_PATH = "data/out_dev/defects_manifest.csv"


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = build_spark_session("silver_tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def manifest(spark: SparkSession) -> DataFrame:
    return spark.read.option("header", True).csv(MANIFEST_PATH)
