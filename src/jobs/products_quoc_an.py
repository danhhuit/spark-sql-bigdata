"""Load and analyze the products assigned to Quốc An."""

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.common.metadata import add_execution_metadata
from src.common.spark_session import create_spark_session


ROOT = Path(__file__).resolve().parents[2]
BRONZE = ROOT / "output" / "bronze" / "products"
SILVER = ROOT / "output" / "silver" / "products"
GOLD = ROOT / "output" / "gold" / "product_analysis"
CATEGORIES = ("LAPTOP", "PHỤ KIỆN", "MÀN HÌNH", "ÂM THANH")
METADATA = ("processed_by", "member_id", "machine_name", "processed_at")


def blank(name: str):
    column = F.trim(F.col(name))
    return column.isNull() | (column == "")


def defects() -> dict:
    return {
        "missing_id": blank("product_id"),
        "missing_name": blank("product_name"),
        "invalid_cost": F.col("cost_price").isNull() | (F.col("cost_price") < 0),
        "invalid_stock": F.col("stock_quantity").isNull() | (F.col("stock_quantity") < 0),
    }


def quality(data: DataFrame) -> dict:
    metrics = data.agg(
        F.count("*").alias("rows"),
        *[F.count_if(rule).alias(name) for name, rule in defects().items()],
    ).first().asDict()
    duplicates = (
        data.where(~blank("product_id"))
        .groupBy(F.upper(F.trim("product_id")).alias("product_id"))
        .count()
        .where(F.col("count") > 1)
        .agg(
            F.count("*").alias("duplicate_keys"),
            F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("extra_duplicate_rows"),
        )
        .first()
        .asDict()
    )
    return {**metrics, **duplicates}


def show_quality(label: str, data: DataFrame) -> None:
    print(label)
    for name, value in quality(data).items():
        print(f"{name} = {value}")


def read_products(spark: SparkSession) -> DataFrame:
    host = os.getenv("POSTGRES_HOST", "127.0.0.1")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "sparkdb")
    return (
        spark.read.format("jdbc")
        .option("url", f"jdbc:postgresql://{host}:{port}/{database}")
        .option("dbtable", "public.products")
        .option("driver", "org.postgresql.Driver")
        .option("user", os.getenv("POSTGRES_USER", "sparkuser"))
        .option("password", os.getenv("POSTGRES_PASSWORD", "sparkpass"))
        .load()
    )


def clean_products(raw: DataFrame) -> DataFrame:
    valid = raw.select(
        F.upper(F.trim("product_id")).alias("product_id"),
        F.initcap(F.trim(F.regexp_replace("product_name", r"\s+", " "))).alias("product_name"),
        F.upper(F.trim(F.regexp_replace("category", r"\s+", " "))).alias("category"),
        F.col("cost_price").try_cast("decimal(12,2)").alias("cost_price"),
        F.col("stock_quantity").try_cast("int").alias("stock_quantity"),
    )
    for rule in defects().values():
        valid = valid.where(~rule)
    valid = valid.withColumn(
        "category",
        F.when(F.col("category").isin(*CATEGORIES), F.col("category")).otherwise(F.lit("KHÁC")),
    )
    preferred = Window.partitionBy("product_id").orderBy(
        "product_name", "category", "cost_price", "stock_quantity"
    )
    unique = (
        valid.withColumn("_row", F.row_number().over(preferred))
        .where(F.col("_row") == 1)
        .drop("_row")
        .withColumn(
            "stock_status",
            F.when(F.col("stock_quantity") == 0, "OUT_OF_STOCK")
            .when(F.col("stock_quantity") < 10, "LOW_STOCK")
            .otherwise("AVAILABLE"),
        )
    )
    return add_execution_metadata(unique)


def run_bronze(spark: SparkSession) -> None:
    raw = read_products(spark)
    raw.write.mode("overwrite").parquet(str(BRONZE))
    snapshot = spark.read.parquet(str(BRONZE))
    print("Source: PostgreSQL public.products via JDBC")
    snapshot.printSchema()
    snapshot.orderBy("product_id").show(20, truncate=False)
    show_quality("BRONZE QUALITY", snapshot)
    print(f"Bronze Parquet = {BRONZE}")


def run_silver(spark: SparkSession) -> None:
    clean = clean_products(spark.read.parquet(str(BRONZE))).cache()
    try:
        before = clean.count()
        clean.write.mode("overwrite").partitionBy("category").parquet(str(SILVER))
        saved = spark.read.parquet(str(SILVER))
        after = saved.count()
        if before == 0 or before != after:
            raise RuntimeError(f"Silver write/read count mismatch: {before} -> {after}")
        saved.printSchema()
        saved.select(
            "product_id", "product_name", "category", "stock_quantity",
            "stock_status", "processed_by", "member_id"
        ).orderBy("product_id").show(10, truncate=False)
        show_quality("SILVER QUALITY", saved)
        print(f"Silver rows before/after write = {before}/{after}")
        print(f"Silver Parquet, partitioned by category = {SILVER}")
    finally:
        clean.unpersist()


def run_gold(spark: SparkSession) -> None:
    silver = spark.read.parquet(str(SILVER))
    silver.createOrReplaceTempView("products")
    by_category = spark.sql("""
        SELECT category, COUNT(*) AS product_count,
               ROUND(AVG(cost_price), 2) AS avg_cost_price
        FROM products
        GROUP BY category
        ORDER BY category
    """)
    by_stock = spark.sql("""
        SELECT stock_status, COUNT(*) AS product_count
        FROM products
        GROUP BY stock_status
        ORDER BY stock_status
    """)
    print("PRODUCT COUNT AND AVERAGE COST BY CATEGORY")
    by_category.show(truncate=False)
    print("PRODUCT COUNT BY STOCK STATUS")
    by_stock.show(truncate=False)
    add_execution_metadata(by_category).write.mode("overwrite").parquet(str(GOLD))
    saved = spark.read.parquet(str(GOLD))
    total = saved.agg(F.sum("product_count")).first()[0]
    if total is None or total != silver.count():
        raise RuntimeError("Gold is empty or its product count differs from Silver")
    print(f"Gold read-back: {saved.count()} categories and {total} products")
    print(f"Gold Parquet = {GOLD}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("bronze", "silver", "gold"))
    args = parser.parse_args()
    load_dotenv(ROOT / ".env")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        print(f"Spark {spark.version} | {spark.sparkContext.appName}")
        {"bronze": run_bronze, "silver": run_silver, "gold": run_gold}[args.stage](spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
