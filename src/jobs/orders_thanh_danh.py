"""Load the raw orders CSV, profile its quality, and write Bronze Parquet."""

from __future__ import annotations

import os
import socket
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    date_format,
    lit,
    month,
    row_number,
    sum as spark_sum,
    to_date,
    trim,
    upper,
    year,
)
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

from src.common.metadata import add_execution_metadata
from src.common.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ORDERS_CSV_PATH = PROJECT_ROOT / "data" / "raw" / "orders.csv"
BRONZE_ORDERS_PATH = PROJECT_ROOT / "output" / "bronze" / "orders"
SILVER_ORDERS_PATH = PROJECT_ROOT / "output" / "silver" / "orders"
GOLD_ROOT_PATH = PROJECT_ROOT / "output" / "gold"
SQL_ROOT_PATH = PROJECT_ROOT / "sql"

EXPECTED_QUALITY_METRICS = {
    "TOTAL_ROWS": 10_000,
    "DUPLICATE_ORDER_ROWS": 25,
    "MISSING_ORDER_DATE": 20,
    "INVALID_QUANTITY": 20,
    "NEGATIVE_UNIT_PRICE": 20,
    "INCONSISTENT_STATUS": 30,
}

EXPECTED_SILVER_METRICS = {
    "SILVER_ROWS": 9_915,
    "DUPLICATE_ORDER_ROWS_AFTER_CLEAN": 0,
    "MISSING_ORDER_ID_AFTER_CLEAN": 0,
    "MISSING_CUSTOMER_ID_AFTER_CLEAN": 0,
    "MISSING_PRODUCT_ID_AFTER_CLEAN": 0,
    "MISSING_ORDER_DATE_AFTER_CLEAN": 0,
    "INVALID_QUANTITY_AFTER_CLEAN": 0,
    "NEGATIVE_UNIT_PRICE_AFTER_CLEAN": 0,
    "INVALID_STATUS_AFTER_CLEAN": 0,
}

VALID_STATUSES = ("COMPLETED", "CANCELLED", "PROCESSING")

GOLD_OUTPUT_PATHS = {
    "orders_by_status": GOLD_ROOT_PATH / "orders_by_status",
    "monthly_sales": GOLD_ROOT_PATH / "monthly_sales",
    "order_kpis": GOLD_ROOT_PATH / "order_kpis",
    "top_sales_month": GOLD_ROOT_PATH / "top_sales_month",
}

ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", LongType(), True),
        StructField("status", StringType(), True),
    ]
)


def load_raw_orders(spark) -> DataFrame:
    """Read the orders CSV with an explicit raw schema."""
    if not ORDERS_CSV_PATH.exists():
        raise FileNotFoundError(
            f"Orders file not found: {ORDERS_CSV_PATH}. "
            "Run 'python scripts/generate_sample_data.py' first."
        )

    return (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(ORDER_SCHEMA)
        .csv(str(ORDERS_CSV_PATH))
    )


def calculate_quality_metrics(orders_raw: DataFrame) -> dict[str, int]:
    """Calculate the documented raw-data quality metrics."""
    duplicate_value = (
        orders_raw.groupBy("order_id")
        .count()
        .filter(col("count") > 1)
        .select(spark_sum(col("count") - 1).alias("duplicate_rows"))
        .first()["duplicate_rows"]
    )

    return {
        "TOTAL_ROWS": orders_raw.count(),
        "DUPLICATE_ORDER_ROWS": int(duplicate_value or 0),
        "MISSING_ORDER_DATE": orders_raw.filter(
            col("order_date").isNull() | (trim(col("order_date")) == "")
        ).count(),
        "INVALID_QUANTITY": orders_raw.filter(
            col("quantity").isNull() | (col("quantity") <= 0)
        ).count(),
        "NEGATIVE_UNIT_PRICE": orders_raw.filter(
            col("unit_price").isNull() | (col("unit_price") < 0)
        ).count(),
        "INCONSISTENT_STATUS": orders_raw.filter(
            col("status").isNull()
            | (col("status") != upper(trim(col("status"))))
        ).count(),
    }


def clean_orders(orders_bronze: DataFrame) -> DataFrame:
    """Clean Bronze orders and derive the Silver analytical columns."""
    normalized = (
        orders_bronze.withColumn("order_id", trim(col("order_id")))
        .withColumn("customer_id", trim(col("customer_id")))
        .withColumn("product_id", trim(col("product_id")))
        .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
        .withColumn("status", upper(trim(col("status"))))
    )

    valid = normalized.filter(
        col("order_id").isNotNull()
        & (col("order_id") != "")
        & col("customer_id").isNotNull()
        & (col("customer_id") != "")
        & col("product_id").isNotNull()
        & (col("product_id") != "")
        & col("order_date").isNotNull()
        & col("quantity").isNotNull()
        & (col("quantity") > 0)
        & col("unit_price").isNotNull()
        & (col("unit_price") >= 0)
        & col("status").isin(*VALID_STATUSES)
    )

    deterministic_order = Window.partitionBy("order_id").orderBy(
        col("order_date").asc(),
        col("customer_id").asc(),
        col("product_id").asc(),
    )

    deduplicated = (
        valid.withColumn("_row_number", row_number().over(deterministic_order))
        .filter(col("_row_number") == 1)
        .drop("_row_number")
    )

    enriched = (
        deduplicated.withColumn(
            "revenue", (col("quantity") * col("unit_price")).cast(LongType())
        )
        .withColumn("year", year(col("order_date")))
        .withColumn("month", month(col("order_date")))
        .withColumn("year_month", date_format(col("order_date"), "yyyy-MM"))
    )

    return add_execution_metadata(enriched).select(
        "order_id",
        "customer_id",
        "product_id",
        "order_date",
        "quantity",
        "unit_price",
        "status",
        "revenue",
        "year",
        "month",
        "year_month",
        "source_file",
        "processed_by",
        "member_id",
        "machine_name",
        "processed_at",
    )


def calculate_silver_quality_metrics(orders_silver: DataFrame) -> dict[str, int]:
    """Return quality metrics that must all pass for Silver orders."""
    duplicate_value = (
        orders_silver.groupBy("order_id")
        .count()
        .filter(col("count") > 1)
        .select(spark_sum(col("count") - 1).alias("duplicate_rows"))
        .first()["duplicate_rows"]
    )

    return {
        "SILVER_ROWS": orders_silver.count(),
        "DUPLICATE_ORDER_ROWS_AFTER_CLEAN": int(duplicate_value or 0),
        "MISSING_ORDER_ID_AFTER_CLEAN": orders_silver.filter(
            col("order_id").isNull() | (trim(col("order_id")) == "")
        ).count(),
        "MISSING_CUSTOMER_ID_AFTER_CLEAN": orders_silver.filter(
            col("customer_id").isNull() | (trim(col("customer_id")) == "")
        ).count(),
        "MISSING_PRODUCT_ID_AFTER_CLEAN": orders_silver.filter(
            col("product_id").isNull() | (trim(col("product_id")) == "")
        ).count(),
        "MISSING_ORDER_DATE_AFTER_CLEAN": orders_silver.filter(
            col("order_date").isNull()
        ).count(),
        "INVALID_QUANTITY_AFTER_CLEAN": orders_silver.filter(
            col("quantity").isNull() | (col("quantity") <= 0)
        ).count(),
        "NEGATIVE_UNIT_PRICE_AFTER_CLEAN": orders_silver.filter(
            col("unit_price").isNull() | (col("unit_price") < 0)
        ).count(),
        "INVALID_STATUS_AFTER_CLEAN": orders_silver.filter(
            col("status").isNull() | (~col("status").isin(*VALID_STATUSES))
        ).count(),
    }


def validate_silver_quality_metrics(metrics: dict[str, int]) -> None:
    """Fail when Silver output violates the documented contract."""
    if metrics != EXPECTED_SILVER_METRICS:
        differences = {
            key: {"expected": EXPECTED_SILVER_METRICS[key], "actual": metrics.get(key)}
            for key in EXPECTED_SILVER_METRICS
            if metrics.get(key) != EXPECTED_SILVER_METRICS[key]
        }
        raise ValueError(f"Silver orders validation failed: {differences}")


def print_silver_quality_metrics(metrics: dict[str, int]) -> None:
    """Print Silver validation in a screenshot-friendly format."""
    print("=" * 60)
    print("SILVER ORDERS QUALITY SUMMARY")
    for metric_name in EXPECTED_SILVER_METRICS:
        print(f"{metric_name}={metrics[metric_name]}")
    print("=" * 60)


def load_sql(filename: str) -> str:
    """Read a version-controlled Spark SQL statement."""
    path = SQL_ROOT_PATH / filename
    if not path.exists():
        raise FileNotFoundError(f"SQL file not found: {path}")
    return path.read_text(encoding="utf-8")


def run_order_analyses(spark, orders_silver: DataFrame) -> dict[str, DataFrame]:
    """Run Thành Danh's Spark SQL analyses against the Silver view."""
    orders_silver.createOrReplaceTempView("orders_silver")
    return {
        "orders_by_status": spark.sql(load_sql("orders_by_status.sql")),
        "monthly_sales": spark.sql(load_sql("sales_by_month.sql")),
        "order_kpis": spark.sql(load_sql("order_kpis.sql")),
        "top_sales_month": spark.sql(load_sql("top_sales_month.sql")),
    }


def write_gold_analyses(analyses: dict[str, DataFrame]) -> dict[str, int]:
    """Persist every Spark SQL result to its Gold Parquet directory."""
    readback_counts: dict[str, int] = {}
    for analysis_name, dataframe in analyses.items():
        output_path = GOLD_OUTPUT_PATHS[analysis_name]
        dataframe.coalesce(1).write.mode("overwrite").parquet(str(output_path))
        readback_counts[analysis_name] = dataframe.sparkSession.read.parquet(
            str(output_path)
        ).count()
    return readback_counts


def validate_quality_metrics(metrics: dict[str, int]) -> None:
    """Fail early when the generated input no longer matches its contract."""
    if metrics != EXPECTED_QUALITY_METRICS:
        differences = {
            key: {"expected": EXPECTED_QUALITY_METRICS[key], "actual": metrics.get(key)}
            for key in EXPECTED_QUALITY_METRICS
            if metrics.get(key) != EXPECTED_QUALITY_METRICS[key]
        }
        raise ValueError(f"Raw orders validation failed: {differences}")


def print_quality_metrics(metrics: dict[str, int]) -> None:
    """Print metrics in a screenshot-friendly format."""
    print("=" * 60)
    print("RAW ORDERS QUALITY SUMMARY")
    for metric_name in EXPECTED_QUALITY_METRICS:
        print(f"{metric_name}={metrics[metric_name]}")
    print("=" * 60)


def build_bronze_orders(orders_raw: DataFrame) -> DataFrame:
    """Preserve raw fields and append ingestion metadata."""
    with_source = orders_raw.withColumn("source_file", lit(str(ORDERS_CSV_PATH)))
    return add_execution_metadata(with_source)


def main() -> None:  # pragma: no cover - exercised by the end-to-end CLI run
    """Run the raw orders ingestion and Bronze persistence job."""
    load_dotenv(PROJECT_ROOT / ".env")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 60)
        print(f"MEMBER_ID={os.getenv('MEMBER_ID', 'unknown')}")
        print(f"MEMBER_NAME={os.getenv('MEMBER_NAME', 'Unknown')}")
        print(f"MACHINE_NAME={socket.gethostname()}")
        print(f"SPARK_VERSION={spark.version}")
        print(f"SOURCE={ORDERS_CSV_PATH}")
        print("=" * 60)

        orders_raw = load_raw_orders(spark).cache()

        print("RAW ORDERS SCHEMA")
        orders_raw.printSchema()

        print("RAW ORDERS SAMPLE")
        orders_raw.show(20, truncate=False)

        metrics = calculate_quality_metrics(orders_raw)
        print_quality_metrics(metrics)
        validate_quality_metrics(metrics)

        orders_bronze = build_bronze_orders(orders_raw)
        orders_bronze.write.mode("overwrite").parquet(str(BRONZE_ORDERS_PATH))

        bronze_rows = spark.read.parquet(str(BRONZE_ORDERS_PATH)).count()
        if bronze_rows != metrics["TOTAL_ROWS"]:
            raise ValueError(
                f"Bronze row count mismatch: expected {metrics['TOTAL_ROWS']}, "
                f"got {bronze_rows}"
            )

        print(f"BRONZE_PATH={BRONZE_ORDERS_PATH}")
        print(f"BRONZE_ROWS={bronze_rows}")
        print("BRONZE_WRITE_STATUS=OK")

        orders_bronze_readback = spark.read.parquet(str(BRONZE_ORDERS_PATH))
        orders_silver = clean_orders(orders_bronze_readback).cache()

        silver_metrics = calculate_silver_quality_metrics(orders_silver)
        print_silver_quality_metrics(silver_metrics)
        validate_silver_quality_metrics(silver_metrics)

        print("SILVER ORDERS SAMPLE")
        orders_silver.show(20, truncate=False)

        orders_silver.write.mode("overwrite").partitionBy("year_month").parquet(
            str(SILVER_ORDERS_PATH)
        )
        orders_silver_readback = spark.read.parquet(str(SILVER_ORDERS_PATH)).cache()
        silver_readback_rows = orders_silver_readback.count()
        silver_partitions = orders_silver_readback.select("year_month").distinct().count()

        if silver_readback_rows != EXPECTED_SILVER_METRICS["SILVER_ROWS"]:
            raise ValueError(
                "Silver row count mismatch after readback: "
                f"expected {EXPECTED_SILVER_METRICS['SILVER_ROWS']}, "
                f"got {silver_readback_rows}"
            )

        print(f"SILVER_PATH={SILVER_ORDERS_PATH}")
        print(f"SILVER_READBACK_ROWS={silver_readback_rows}")
        print(f"SILVER_PARTITIONS={silver_partitions}")
        print("SILVER_WRITE_STATUS=OK")

        analyses = run_order_analyses(spark, orders_silver_readback)

        print("SPARK SQL - ORDERS BY STATUS")
        analyses["orders_by_status"].show(truncate=False)
        print("SPARK SQL - MONTHLY SALES")
        analyses["monthly_sales"].show(40, truncate=False)
        print("SPARK SQL - ORDER KPIS")
        analyses["order_kpis"].show(truncate=False)
        print("SPARK SQL - TOP SALES MONTH")
        analyses["top_sales_month"].show(truncate=False)

        gold_counts = write_gold_analyses(analyses)
        for analysis_name, row_count in gold_counts.items():
            print(f"GOLD_{analysis_name.upper()}_ROWS={row_count}")
            print(f"GOLD_{analysis_name.upper()}_PATH={GOLD_OUTPUT_PATHS[analysis_name]}")
        print("GOLD_WRITE_STATUS=OK")
    finally:
        spark.stop()


if __name__ == "__main__":  # pragma: no cover - module entry point
    main()

