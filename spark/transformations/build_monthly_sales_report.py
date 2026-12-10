
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    date_format,
    sum,
    count,
    avg,
    when,
    round
)

BASE_DIR = Path(__file__).resolve().parents[2]

GOLD_INPUT = BASE_DIR / "data" / "gold" / "gold_sales"

REPORT_OUTPUT = (
    BASE_DIR / "data" / "gold" / "monthly_sales_report"
)

spark = (
    SparkSession.builder
    .appName("ShopKart_Monthly_Sales_Report")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Read Gold Sales dataset
gold_sales = spark.read.parquet(str(GOLD_INPUT))

# 2. Extract year and month
gold_sales = gold_sales.withColumn(
    "sales_month",
    date_format(col("order_date"), "yyyy-MM")
)

# 3. Group records by month and calculate metrics
monthly_report = (
    gold_sales
    .groupBy("sales_month")
    .agg(
        count("order_id").alias("total_orders"),

        round(
            sum("gross_order_amount"), 2
        ).alias("gross_sales"),

        round(
            sum("successful_payment_amount"), 2
        ).alias("successful_payment_amount"),

        sum(
            when(col("payment_status") == "SUCCESS", 1).otherwise(0)
        ).alias("successful_payments"),

        sum(
            when(col("payment_status") == "FAILED", 1).otherwise(0)
        ).alias("failed_payments"),

        sum(
            when(col("payment_status") == "PENDING", 1).otherwise(0)
        ).alias("pending_payments"),

        round(
            avg("gross_order_amount"), 2
        ).alias("average_order_value")
    )
    .orderBy("sales_month")
)

# 4. Save the monthly report
monthly_report.write.mode("overwrite").parquet(
    str(REPORT_OUTPUT)
)

# 5. Display results
print("\n========== MONTHLY SALES REPORT ==========")

monthly_report.show(50, truncate=False)

print("\nTotal reporting months:", monthly_report.count())

spark.stop()
