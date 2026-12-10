
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum,
    when,
    round
)

BASE_DIR = Path(__file__).resolve().parents[2]

GOLD_INPUT = BASE_DIR / "data" / "gold" / "gold_sales"

REPORT_OUTPUT = (
    BASE_DIR / "data" / "gold" / "payment_performance_report"
)

spark = (
    SparkSession.builder
    .appName("ShopKart_Payment_Performance_Report")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Read Gold Sales dataset
gold_sales = spark.read.parquet(str(GOLD_INPUT))

# 2. Calculate payment metrics
payment_report = gold_sales.agg(

    count("payment_id").alias("total_payments"),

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
        sum("successful_payment_amount"), 2
    ).alias("successful_payment_amount")
)

# 3. Calculate payment percentages
payment_report = (
    payment_report
    .withColumn(
        "success_rate_pct",
        round(
            col("successful_payments") / col("total_payments") * 100,
            2
        )
    )
    .withColumn(
        "failure_rate_pct",
        round(
            col("failed_payments") / col("total_payments") * 100,
            2
        )
    )
    .withColumn(
        "pending_rate_pct",
        round(
            col("pending_payments") / col("total_payments") * 100,
            2
        )
    )
)

# 4. Save report
payment_report.write.mode("overwrite").parquet(
    str(REPORT_OUTPUT)
)

# 5. Display results
print("\n========== PAYMENT PERFORMANCE REPORT ==========")

payment_report.show(truncate=False)

spark.stop()
