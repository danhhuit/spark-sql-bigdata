"""Load the raw orders CSV, profile its quality, and write Bronze Parquet."""

from __future__ import annotations

import os
import socket
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    input_file_name,
    sum as spark_sum,
    trim,
    upper,
)
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.common.metadata import add_execution_metadata
from src.common.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
ORDERS_CSV_PATH = PROJECT_ROOT / "data" / "raw" / "orders.csv"
BRONZE_ORDERS_PATH = PROJECT_ROOT / "output" / "bronze" / "orders"

EXPECTED_QUALITY_METRICS = {
    "TOTAL_ROWS": 10_000,
    "DUPLICATE_ORDER_ROWS": 25,
    "MISSING_ORDER_DATE": 20,
    "INVALID_QUANTITY": 20,
    "NEGATIVE_UNIT_PRICE": 20,
    "INCONSISTENT_STATUS": 30,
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
    with_source = orders_raw.withColumn("source_file", input_file_name())
    return add_execution_metadata(with_source)


def main() -> None:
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
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

