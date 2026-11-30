"""Behavior tests for Thành Danh's orders Bronze, Silver, and Gold flow."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql.functions import col, sum as spark_sum

import src.jobs.orders_thanh_danh as orders_job
from src.jobs.orders_thanh_danh import (
    EXPECTED_QUALITY_METRICS,
    EXPECTED_SILVER_METRICS,
    build_bronze_orders,
    calculate_quality_metrics,
    calculate_silver_quality_metrics,
    clean_orders,
    load_raw_orders,
    load_sql,
    print_quality_metrics,
    print_silver_quality_metrics,
    run_order_analyses,
    validate_quality_metrics,
    validate_silver_quality_metrics,
    write_gold_analyses,
)


@pytest.mark.spark
def test_raw_orders_match_documented_quality_contract(spark):
    orders_raw = load_raw_orders(spark)

    assert calculate_quality_metrics(orders_raw) == EXPECTED_QUALITY_METRICS


@pytest.mark.spark
def test_clean_orders_produce_expected_silver_contract(spark):
    orders_raw = load_raw_orders(spark)
    orders_bronze = build_bronze_orders(orders_raw)

    orders_silver = clean_orders(orders_bronze).cache()
    metrics = calculate_silver_quality_metrics(orders_silver)

    assert metrics == EXPECTED_SILVER_METRICS
    assert orders_silver.filter(col("revenue") < 0).count() == 0
    assert orders_silver.filter(col("year_month").isNull()).count() == 0


@pytest.mark.spark
def test_bronze_metadata_contains_source_file(spark):
    orders_bronze = build_bronze_orders(load_raw_orders(spark))

    source_files = {
        row["source_file"]
        for row in orders_bronze.select("source_file").distinct().collect()
    }

    assert len(source_files) == 1
    assert Path(next(iter(source_files))).name == "orders.csv"


@pytest.mark.spark
def test_status_values_are_normalized_after_cleaning(spark):
    orders_silver = clean_orders(build_bronze_orders(load_raw_orders(spark)))

    actual_statuses = {row["status"] for row in orders_silver.select("status").distinct().collect()}

    assert actual_statuses == {"COMPLETED", "CANCELLED", "PROCESSING"}


@pytest.mark.spark
def test_monthly_sales_reconcile_with_completed_order_revenue(spark):
    orders_silver = clean_orders(build_bronze_orders(load_raw_orders(spark))).cache()
    analyses = run_order_analyses(spark, orders_silver)

    completed_revenue = (
        orders_silver.filter(col("status") == "COMPLETED")
        .select(spark_sum("revenue").alias("revenue"))
        .first()["revenue"]
    )
    monthly_revenue = (
        analyses["monthly_sales"]
        .select(spark_sum("total_revenue").alias("revenue"))
        .first()["revenue"]
    )

    assert monthly_revenue == completed_revenue
    assert analyses["order_kpis"].count() == 1
    assert analyses["top_sales_month"].count() == 1
    assert analyses["orders_by_status"].count() == 3


def test_raw_validation_rejects_changed_input_contract():
    invalid = dict(EXPECTED_QUALITY_METRICS)
    invalid["TOTAL_ROWS"] -= 1

    with pytest.raises(ValueError, match="Raw orders validation failed"):
        validate_quality_metrics(invalid)


def test_silver_validation_rejects_invalid_output_contract():
    invalid = dict(EXPECTED_SILVER_METRICS)
    invalid["SILVER_ROWS"] += 1

    with pytest.raises(ValueError, match="Silver orders validation failed"):
        validate_silver_quality_metrics(invalid)


@pytest.mark.spark
def test_missing_orders_file_has_actionable_error(spark, monkeypatch, tmp_path):
    monkeypatch.setattr(orders_job, "ORDERS_CSV_PATH", tmp_path / "missing.csv")

    with pytest.raises(FileNotFoundError, match="generate_sample_data.py"):
        load_raw_orders(spark)


def test_missing_sql_file_has_actionable_error(monkeypatch, tmp_path):
    monkeypatch.setattr(orders_job, "SQL_ROOT_PATH", tmp_path)

    with pytest.raises(FileNotFoundError, match="SQL file not found"):
        load_sql("missing.sql")


def test_quality_summaries_are_printed(capsys):
    print_quality_metrics(EXPECTED_QUALITY_METRICS)
    print_silver_quality_metrics(EXPECTED_SILVER_METRICS)

    output = capsys.readouterr().out
    assert "RAW ORDERS QUALITY SUMMARY" in output
    assert "TOTAL_ROWS=10000" in output
    assert "SILVER ORDERS QUALITY SUMMARY" in output
    assert "SILVER_ROWS=9915" in output


@pytest.mark.spark
def test_gold_analyses_are_written_and_read_back(spark, monkeypatch, tmp_path):
    orders_silver = clean_orders(build_bronze_orders(load_raw_orders(spark)))
    analyses = run_order_analyses(spark, orders_silver)
    temporary_paths = {
        analysis_name: tmp_path / analysis_name for analysis_name in analyses
    }
    monkeypatch.setattr(orders_job, "GOLD_OUTPUT_PATHS", temporary_paths)

    counts = write_gold_analyses(analyses)

    assert counts == {
        "orders_by_status": 3,
        "monthly_sales": 35,
        "order_kpis": 1,
        "top_sales_month": 1,
    }
    assert all(path.exists() for path in temporary_paths.values())

