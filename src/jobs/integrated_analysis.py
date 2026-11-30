"""Join the three Silver sources and produce integrated Spark SQL analyses."""

from __future__ import annotations

import os
import socket
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession, functions as F

from src.common.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ORDERS_SILVER_PATH = PROJECT_ROOT / "output" / "silver" / "orders"
CUSTOMERS_SILVER_PATH = PROJECT_ROOT / "output" / "silver" / "customers"
PRODUCTS_SILVER_PATH = PROJECT_ROOT / "output" / "silver" / "products"
INTEGRATED_SILVER_PATH = PROJECT_ROOT / "output" / "silver" / "integrated_orders"
GOLD_ROOT_PATH = PROJECT_ROOT / "output" / "gold"

SQL_PATHS = {
    "sales_by_region": PROJECT_ROOT / "sql" / "sales_by_region.sql",
    "sales_by_category": PROJECT_ROOT / "sql" / "sales_by_category.sql",
}

EXPECTED_INTEGRATION_METRICS = {
    "ORDERS_SILVER_ROWS": 9_915,
    "CUSTOMERS_SILVER_ROWS": 2_000,
    "PRODUCTS_SILVER_ROWS": 100,
    "CUSTOMER_DUPLICATE_KEYS": 0,
    "PRODUCT_DUPLICATE_KEYS": 0,
    "JOINED_ROWS": 9_915,
    "JOINED_DUPLICATE_ORDER_ROWS": 0,
    "UNMATCHED_CUSTOMERS": 0,
    "UNMATCHED_PRODUCTS": 0,
    "ORIGINAL_COMPLETED_REVENUE": 26_769_103_000,
    "JOINED_COMPLETED_REVENUE": 26_769_103_000,
}


def _read_required_parquet(spark: SparkSession, path: Path, label: str) -> DataFrame:
    """Read a required Silver dataset with an actionable missing-data error."""
    if not path.exists():
        raise FileNotFoundError(
            f"Missing {label} Silver data at {path}. Run its source pipeline first."
        )
    return spark.read.parquet(str(path))


def read_silver_sources(
    spark: SparkSession,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Read orders, customers and products from their Silver Parquet paths."""
    return (
        _read_required_parquet(spark, ORDERS_SILVER_PATH, "orders"),
        _read_required_parquet(spark, CUSTOMERS_SILVER_PATH, "customers"),
        _read_required_parquet(spark, PRODUCTS_SILVER_PATH, "products"),
    )


def build_integrated_orders(
    orders: DataFrame,
    customers: DataFrame,
    products: DataFrame,
) -> DataFrame:
    """Enrich every order with customer and product dimensions using left joins."""
    customer_dimension = customers.select(
        "customer_id",
        "region",
        "customer_segment",
        "city",
        "signup_year",
        F.lit(True).alias("customer_matched"),
    )
    product_dimension = products.select(
        "product_id",
        "product_name",
        "category",
        "cost_price",
        "stock_status",
        F.lit(True).alias("product_matched"),
    )

    integrated = (
        orders.join(customer_dimension, on="customer_id", how="left")
        .join(product_dimension, on="product_id", how="left")
        .withColumn(
            "customer_matched",
            F.coalesce(F.col("customer_matched"), F.lit(False)),
        )
        .withColumn(
            "product_matched",
            F.coalesce(F.col("product_matched"), F.lit(False)),
        )
        .withColumn(
            "product_cost",
            (F.col("quantity") * F.col("cost_price")).cast("decimal(20,2)"),
        )
        .withColumn(
            "profit",
            (
                F.col("revenue").cast("decimal(20,2)")
                - F.col("product_cost")
            ).cast("decimal(20,2)"),
        )
    )
    return integrated


def _duplicate_key_count(data: DataFrame, key: str) -> int:
    return data.groupBy(key).count().where(F.col("count") > 1).count()


def _completed_revenue(data: DataFrame) -> int:
    value = (
        data.where(F.col("status") == "COMPLETED")
        .agg(F.coalesce(F.sum("revenue"), F.lit(0)).alias("revenue"))
        .first()
        .revenue
    )
    return int(value)


def calculate_integration_metrics(
    orders: DataFrame,
    customers: DataFrame,
    products: DataFrame,
    integrated: DataFrame,
) -> dict[str, int]:
    """Calculate source, key-matching and revenue-reconciliation metrics."""
    joined_rows = integrated.count()
    return {
        "ORDERS_SILVER_ROWS": orders.count(),
        "CUSTOMERS_SILVER_ROWS": customers.count(),
        "PRODUCTS_SILVER_ROWS": products.count(),
        "CUSTOMER_DUPLICATE_KEYS": _duplicate_key_count(customers, "customer_id"),
        "PRODUCT_DUPLICATE_KEYS": _duplicate_key_count(products, "product_id"),
        "JOINED_ROWS": joined_rows,
        "JOINED_DUPLICATE_ORDER_ROWS": joined_rows
        - integrated.select("order_id").distinct().count(),
        "UNMATCHED_CUSTOMERS": integrated.where(~F.col("customer_matched")).count(),
        "UNMATCHED_PRODUCTS": integrated.where(~F.col("product_matched")).count(),
        "ORIGINAL_COMPLETED_REVENUE": _completed_revenue(orders),
        "JOINED_COMPLETED_REVENUE": _completed_revenue(integrated),
    }


def validate_integration_metrics(metrics: dict[str, int]) -> None:
    """Reject any integration result that differs from the agreed data contract."""
    differences = {
        name: {"expected": expected, "actual": metrics.get(name)}
        for name, expected in EXPECTED_INTEGRATION_METRICS.items()
        if metrics.get(name) != expected
    }
    if differences:
        raise ValueError(f"Integration quality contract failed: {differences}")


def print_integration_summary(metrics: dict[str, int]) -> None:
    print("=" * 72)
    print("THREE-SOURCE JOIN QUALITY SUMMARY")
    for name in EXPECTED_INTEGRATION_METRICS:
        print(f"{name}={metrics[name]}")
    print("=" * 72)


def _read_sql(path: Path) -> str:
    if not path.is_file():
        raise FileNotFoundError(f"Missing Spark SQL file: {path}")
    return path.read_text(encoding="utf-8")


def run_integrated_analyses(integrated: DataFrame) -> dict[str, DataFrame]:
    """Register the joined view and execute version-controlled Spark SQL."""
    integrated.createOrReplaceTempView("integrated_orders")
    return {name: integrated.sparkSession.sql(_read_sql(path)) for name, path in SQL_PATHS.items()}


def write_integration_outputs(
    integrated: DataFrame,
    analyses: dict[str, DataFrame],
    *,
    silver_path: Path = INTEGRATED_SILVER_PATH,
    gold_root: Path = GOLD_ROOT_PATH,
) -> dict[str, int]:
    """Write/read the integrated Silver and aggregate Gold Parquet datasets."""
    integrated.repartition("year_month").write.mode("overwrite").partitionBy(
        "year_month"
    ).parquet(str(silver_path))
    counts = {
        "integrated_orders": integrated.sparkSession.read.parquet(
            str(silver_path)
        ).count()
    }
    for name, result in analyses.items():
        output_path = gold_root / name
        result.coalesce(1).write.mode("overwrite").parquet(str(output_path))
        counts[name] = integrated.sparkSession.read.parquet(str(output_path)).count()
    return counts


def main() -> None:  # pragma: no cover - exercised as the end-to-end CLI
    load_dotenv(PROJECT_ROOT / ".env")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print("=" * 72)
        print(f"MEMBER_ID={os.getenv('MEMBER_ID', 'unknown')}")
        print(f"MEMBER_NAME={os.getenv('MEMBER_NAME', 'Unknown')}")
        print(f"MACHINE_NAME={socket.gethostname()}")
        print(f"SPARK_VERSION={spark.version}")
        print("JOIN=orders LEFT JOIN customers LEFT JOIN products")
        print("=" * 72)

        orders, customers, products = read_silver_sources(spark)
        integrated = build_integrated_orders(orders, customers, products).cache()
        metrics = calculate_integration_metrics(
            orders, customers, products, integrated
        )
        validate_integration_metrics(metrics)
        print_integration_summary(metrics)

        print("INTEGRATED ORDERS SAMPLE")
        integrated.select(
            "order_id",
            "customer_id",
            "region",
            "product_id",
            "category",
            "status",
            "revenue",
            "product_cost",
            "profit",
            "customer_matched",
            "product_matched",
        ).show(20, truncate=False)

        analyses = run_integrated_analyses(integrated)
        print("SPARK SQL - SALES BY REGION")
        analyses["sales_by_region"].show(truncate=False)
        print("SPARK SQL - SALES AND PROFIT BY CATEGORY")
        analyses["sales_by_category"].show(truncate=False)

        counts = write_integration_outputs(integrated, analyses)
        print(f"INTEGRATED_SILVER_PATH={INTEGRATED_SILVER_PATH}")
        for name, count in counts.items():
            print(f"{name.upper()}_ROWS={count}")
        print("INTEGRATION_WRITE_STATUS=OK")
        integrated.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":  # pragma: no cover
    main()

