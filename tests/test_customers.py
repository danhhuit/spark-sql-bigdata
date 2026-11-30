"""Unit tests for Silver customers data owned by Hồng Vỹ (Section 9.2)."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.spark_session import create_spark_session
from src.jobs.customers_hong_vy import ALLOWED_REGIONS, EMAIL_REGEX


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = create_spark_session()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def customers_silver(spark: SparkSession) -> DataFrame:
    silver_path = Path(__file__).resolve().parents[1] / "output" / "silver" / "customers"
    assert silver_path.exists(), f"Missing Silver output at {silver_path}"
    return spark.read.parquet(str(silver_path))


def test_customer_id_not_null(customers_silver: DataFrame) -> None:
    null_count = customers_silver.filter(
        F.col("customer_id").isNull() | (F.trim(F.col("customer_id")) == "")
    ).count()
    assert null_count == 0


def test_customer_id_unique(customers_silver: DataFrame) -> None:
    dup_count = (
        customers_silver.groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    assert dup_count == 0


def test_full_name_not_empty(customers_silver: DataFrame) -> None:
    empty_count = customers_silver.filter(
        F.col("full_name").isNull() | (F.trim(F.col("full_name")) == "")
    ).count()
    assert empty_count == 0


def test_email_valid_format(customers_silver: DataFrame) -> None:
    bad_email_count = customers_silver.filter(
        F.col("email").isNull() | (~F.col("email").rlike(EMAIL_REGEX))
    ).count()
    assert bad_email_count == 0


def test_region_in_allowed_list(customers_silver: DataFrame) -> None:
    invalid_region_count = customers_silver.filter(
        ~F.col("region").isin(*ALLOWED_REGIONS)
    ).count()
    assert invalid_region_count == 0
