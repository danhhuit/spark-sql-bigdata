"""Customers ETL job owned by Hồng Vỹ (Section 9 of the project guide)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.common.metadata import add_execution_metadata
from src.common.spark_session import create_spark_session

EMAIL_REGEX = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
ALLOWED_REGIONS = ("NORTH", "CENTRAL", "SOUTH")

RAW_CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("region", StringType(), True),
        StructField("signup_date", StringType(), True),
    ]
)


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _parse_signup_date(col_name: str = "signup_date") -> F.Column:
    """Parse yyyy-MM-dd safely under Spark 4 ANSI mode (returns NULL on invalid)."""
    return F.expr(f"try_to_date(trim({col_name}), 'yyyy-MM-dd')")


def _normalize_region(col_expr: F.Column) -> F.Column:
    cleaned = F.upper(F.trim(col_expr))
    return (
        F.when(cleaned.isin("NORTH", "MIEN BAC", "BAC"), F.lit("NORTH"))
        .when(cleaned.isin("CENTRAL", "MIEN TRUNG", "TRUNG"), F.lit("CENTRAL"))
        .when(cleaned.isin("SOUTH", "MIEN NAM", "NAM"), F.lit("SOUTH"))
        .otherwise(cleaned)
    )


def run_customers_etl(spark: SparkSession) -> dict[str, int]:
    """Execute Bronze -> Silver -> Gold (customer_analysis) pipeline for customers."""
    root = _project_root()
    raw_path = str(root / "data" / "raw" / "customers.json")
    bronze_path = str(root / "output" / "bronze" / "customers")
    silver_path = str(root / "output" / "silver" / "customers")
    gold_path = str(root / "output" / "gold" / "customer_analysis")

    # ------------------------------------------------------------------
    # NGAY 1: Nap du lieu goc, in schema, dem loi va luu Bronze
    # ------------------------------------------------------------------
    df_raw = spark.read.schema(RAW_CUSTOMERS_SCHEMA).json(raw_path)

    print("=== SCHEMA DU LIEU KHACH HANG GOC ===")
    df_raw.printSchema()

    print("=== 20 DONG DU LIEU GOC DAU TIEN ===")
    df_raw.show(20, truncate=False)

    total_raw = df_raw.count()
    dup_ids = (
        df_raw.groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
        .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("dups"))
        .collect()[0]["dups"]
    )
    missing_name = df_raw.filter(
        F.col("full_name").isNull() | (F.trim(F.col("full_name")) == "")
    ).count()
    invalid_email = df_raw.filter(
        F.col("email").isNull() | (~F.trim(F.col("email")).rlike(EMAIL_REGEX))
    ).count()
    invalid_date = df_raw.filter(_parse_signup_date().isNull()).count()

    print("=== THONG KE LOI DU LIEU GOC (RAW / BRONZE) ===")
    print(f"Tong so dong goc          : {total_raw}")
    print(f"So customer_id bi trung   : {dup_ids}")
    print(f"So dong thieu full_name   : {missing_name}")
    print(f"So dong email sai dinh dang: {invalid_email}")
    print(f"So ngay dang ky khong hop le: {invalid_date}")

    df_raw.write.mode("overwrite").parquet(bronze_path)
    print(f"Da luu Bronze tai: {bronze_path}\n")

    # ------------------------------------------------------------------
    # NGAY 2: Lam sach, bien doi, them metadata va luu Silver
    # ------------------------------------------------------------------
    df_clean: DataFrame = (
        df_raw.withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("full_name", F.initcap(F.trim(F.col("full_name"))))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("city", F.initcap(F.trim(F.col("city"))))
        .withColumn("region", _normalize_region(F.col("region")))
        .withColumn("signup_date", _parse_signup_date("signup_date"))
        .filter(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
        .filter(F.col("full_name").isNotNull() & (F.col("full_name") != ""))
        .filter(F.col("email").isNotNull() & F.col("email").rlike(EMAIL_REGEX))
        .filter(F.col("signup_date").isNotNull())
        .filter(F.col("region").isin(*ALLOWED_REGIONS))
        .dropDuplicates(["customer_id"])
        .withColumn("signup_year", F.year(F.col("signup_date")))
        .withColumn(
            "customer_segment",
            F.when(F.col("signup_year") <= 2023, F.lit("VIP"))
            .when(F.col("signup_year") == 2024, F.lit("LOYAL"))
            .otherwise(F.lit("NEW")),
        )
    )
    df_clean = add_execution_metadata(df_clean)

    print("=== SCHEMA SAU BIEN DOI (SILVER) ===")
    df_clean.printSchema()

    total_clean = df_clean.count()
    dup_after = (
        df_clean.groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    invalid_email_after = df_clean.filter(
        ~F.col("email").rlike(EMAIL_REGEX)
    ).count()
    invalid_date_after = df_clean.filter(F.col("signup_date").isNull()).count()

    print("=== KIEM TRA CHAT LUONG SAU LAM SACH ===")
    print(f"Tong so dong sau lam sach  : {total_clean}")
    print(f"So khoa trung sau lam sach : {dup_after}")
    print(f"So email sai sau lam sach  : {invalid_email_after}")
    print(f"So ngay loi sau lam sach   : {invalid_date_after}")
    df_clean.show(10, truncate=False)

    df_clean.write.mode("overwrite").partitionBy("region").parquet(silver_path)
    print(f"Da luu Silver (partitionBy region) tai: {silver_path}\n")

    # ------------------------------------------------------------------
    # NGAY 3 (Truoc JOIN): Spark SQL, luu Gold & doc lai kiem tra
    # ------------------------------------------------------------------
    df_clean.createOrReplaceTempView("customers")

    print("=== SPARK SQL: DEM KHACH HANG THEO VUNG (REGION) ===")
    q_region = spark.sql(
        """
        SELECT region, COUNT(*) AS total_customers
        FROM customers
        GROUP BY region
        ORDER BY total_customers DESC
        """
    )
    q_region.show()

    print("=== SPARK SQL: DEM KHACH HANG THEO NAM DANG KY ===")
    q_year = spark.sql(
        """
        SELECT signup_year, COUNT(*) AS total_customers
        FROM customers
        GROUP BY signup_year
        ORDER BY signup_year
        """
    )
    q_year.show()

    print("=== SPARK SQL: DEM KHACH HANG THEO PHAN KHUC ===")
    q_segment = spark.sql(
        """
        SELECT customer_segment, COUNT(*) AS total_customers
        FROM customers
        GROUP BY customer_segment
        ORDER BY total_customers DESC
        """
    )
    q_segment.show()

    q_region_gold = add_execution_metadata(q_region)
    q_region_gold.write.mode("overwrite").parquet(gold_path)
    print(f"Da luu Gold (customer_analysis) tai: {gold_path}\n")

    # Doc lai Silver va Gold de doi chieu
    silver_read_back = spark.read.parquet(silver_path)
    gold_read_back = spark.read.parquet(gold_path)
    print(f"Kiem tra doc lai Silver: {silver_read_back.count()} dong (truoc khi luu: {total_clean} dong)")
    print(f"Kiem tra doc lai Gold  : {gold_read_back.count()} dong (khong rong: {gold_read_back.count() > 0})")

    return {
        "total_raw": total_raw,
        "total_clean": total_clean,
        "silver_read_back": silver_read_back.count(),
        "gold_rows": gold_read_back.count(),
    }


def main() -> None:
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_customers_etl(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
