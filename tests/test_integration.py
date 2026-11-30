"""Contract tests for the three-source Spark SQL integration pipeline."""

from __future__ import annotations

from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from src.jobs.integrated_analysis import (
    EXPECTED_INTEGRATION_METRICS,
    _read_required_parquet,
    _read_sql,
    build_integrated_orders,
    calculate_integration_metrics,
    print_integration_summary,
    read_silver_sources,
    run_integrated_analyses,
    validate_integration_metrics,
    write_integration_outputs,
)


@pytest.fixture(scope="module")
def integrated_data(spark):
    orders, customers, products = read_silver_sources(spark)
    integrated = build_integrated_orders(orders, customers, products).cache()
    yield orders, customers, products, integrated
    integrated.unpersist()


def test_join_preserves_all_orders_and_matches_dimension_keys(integrated_data):
    orders, customers, products, integrated = integrated_data
    metrics = calculate_integration_metrics(orders, customers, products, integrated)

    assert metrics == EXPECTED_INTEGRATION_METRICS
    validate_integration_metrics(metrics)


def test_joined_order_ids_remain_unique(integrated_data):
    orders, _, _, integrated = integrated_data

    assert integrated.count() == orders.count()
    assert integrated.select("order_id").distinct().count() == integrated.count()


def test_every_order_has_customer_and_product_attributes(integrated_data):
    _, _, _, integrated = integrated_data

    missing_dimensions = integrated.filter(
        (~F.col("customer_matched"))
        | (~F.col("product_matched"))
        | F.col("region").isNull()
        | F.col("category").isNull()
        | F.col("cost_price").isNull()
    ).count()
    assert missing_dimensions == 0


def test_financial_columns_are_consistent(integrated_data):
    _, _, _, integrated = integrated_data

    invalid = integrated.filter(
        F.col("product_cost").isNull()
        | F.col("profit").isNull()
        | (F.col("product_cost") < 0)
        | (F.col("revenue") != F.col("quantity") * F.col("unit_price"))
        | (F.col("profit") != F.col("revenue") - F.col("product_cost"))
    ).count()
    assert invalid == 0


def test_sql_analyses_reconcile_completed_revenue(integrated_data):
    _, _, _, integrated = integrated_data
    analyses = run_integrated_analyses(integrated)
    expected_revenue = 26_769_103_000

    region_totals = analyses["sales_by_region"].agg(
        F.sum("completed_orders").alias("orders"),
        F.sum("total_revenue").alias("revenue"),
    ).first()
    category_totals = analyses["sales_by_category"].agg(
        F.sum("completed_orders").alias("orders"),
        F.sum("total_revenue").alias("revenue"),
        F.sum("total_profit").alias("profit"),
    ).first()

    assert region_totals.orders == category_totals.orders == 8_869
    assert region_totals.revenue == category_totals.revenue == expected_revenue
    assert isinstance(category_totals.profit, Decimal)


def test_validation_rejects_changed_join_contract():
    invalid = dict(EXPECTED_INTEGRATION_METRICS)
    invalid["UNMATCHED_CUSTOMERS"] = 1

    with pytest.raises(ValueError, match="UNMATCHED_CUSTOMERS"):
        validate_integration_metrics(invalid)


def test_missing_integration_inputs_have_actionable_errors(spark, tmp_path):
    missing_parquet = tmp_path / "missing_silver"
    missing_sql = tmp_path / "missing.sql"

    with pytest.raises(FileNotFoundError, match="Run its source pipeline first"):
        _read_required_parquet(spark, missing_parquet, "example")
    with pytest.raises(FileNotFoundError, match="Missing Spark SQL file"):
        _read_sql(missing_sql)


def test_integration_summary_prints_every_contract_metric(capsys):
    print_integration_summary(EXPECTED_INTEGRATION_METRICS)
    output = capsys.readouterr().out

    assert "THREE-SOURCE JOIN QUALITY SUMMARY" in output
    assert "JOINED_ROWS=9915" in output
    assert "UNMATCHED_CUSTOMERS=0" in output
    assert "UNMATCHED_PRODUCTS=0" in output


def test_outputs_can_be_written_and_read_back(spark, integrated_data, tmp_path):
    _, _, _, integrated = integrated_data
    analyses = run_integrated_analyses(integrated)
    silver_path = tmp_path / "integrated_orders"
    gold_root = tmp_path / "gold"

    counts = write_integration_outputs(
        integrated,
        analyses,
        silver_path=silver_path,
        gold_root=gold_root,
    )

    assert counts == {
        "integrated_orders": 9_915,
        "sales_by_region": 3,
        "sales_by_category": 4,
    }
    assert spark.read.parquet(str(silver_path)).count() == 9_915

