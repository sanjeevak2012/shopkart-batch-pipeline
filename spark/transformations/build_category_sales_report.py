
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum,
    count,
    avg,
    countDistinct,
    round
)

BASE_DIR = Path(__file__).resolve().parents[2]

GOLD_INPUT = BASE_DIR / "data" / "gold" / "gold_sales"

REPORT_OUTPUT = (
    BASE_DIR / "data" / "gold" / "category_sales_report"
)

spark = (
    SparkSession.builder
    .appName("ShopKart_Category_Sales_Report")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Read Gold Sales
gold_sales = spark.read.parquet(str(GOLD_INPUT))

# 2. Group by product category
category_report = (
    gold_sales
    .groupBy("category")
    .agg(
        countDistinct("order_id").alias("total_orders"),

        sum("quantity").alias("units_sold"),

        round(
            sum("gross_order_amount"), 2
        ).alias("gross_revenue"),

        round(
            sum("successful_payment_amount"), 2
        ).alias("successful_payment_amount"),

        round(
            avg("gross_order_amount"), 2
        ).alias("average_order_value")
    )
    .orderBy(col("gross_revenue").desc())
)

# 3. Save report
category_report.write.mode("overwrite").parquet(
    str(REPORT_OUTPUT)
)

# 4. Display report
print("\n========== CATEGORY SALES REPORT ==========")

category_report.show(truncate=False)

print("\nTotal categories:", category_report.count())

spark.stop()
