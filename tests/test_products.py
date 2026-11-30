import re

import pytest

from src.common.spark_session import create_spark_session
from src.jobs.products_quoc_an import BRONZE, CATEGORIES, METADATA, SILVER, quality


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session()
    yield session
    session.stop()


def test_bronze_contains_120_rows_with_expected_defects(spark):
    assert quality(spark.read.parquet(str(BRONZE))) == {
        "rows": 120,
        "missing_id": 3,
        "missing_name": 4,
        "invalid_cost": 4,
        "invalid_stock": 4,
        "duplicate_keys": 5,
        "extra_duplicate_rows": 5,
    }


@pytest.fixture(scope="module")
def products(spark):
    return spark.read.parquet(str(SILVER)).collect()


def test_exactly_100_unique_product_codes(products):
    assert sorted(row.product_id or "" for row in products) == [
        f"P{number:03}" for number in range(1, 101)
    ]


def test_names_and_categories_are_normalized(products):
    assert all(row.product_name and re.fullmatch(r"\S+( \S+)*", row.product_name) for row in products)
    assert {row.category for row in products} == set(CATEGORIES)


def test_cost_and_stock_are_nonnegative(products):
    assert all(row.cost_price is not None and row.cost_price >= 0 for row in products)
    assert all(row.stock_quantity is not None and row.stock_quantity >= 0 for row in products)


def test_stock_status_matches_quantity(products):
    for row in products:
        quantity = row.stock_quantity
        expected = "OUT_OF_STOCK" if quantity == 0 else "LOW_STOCK" if quantity < 10 else "AVAILABLE"
        assert row.stock_status == expected
    assert {row.stock_status for row in products} == {"AVAILABLE", "LOW_STOCK", "OUT_OF_STOCK"}


def test_execution_metadata_is_present(products):
    assert all(all(row[name] for name in METADATA) for row in products)
