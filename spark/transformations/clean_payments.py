
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when, row_number
from pyspark.sql.window import Window

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = BASE_DIR / "data" / "incoming" / "payments.csv"
ORDERS_PATH = BASE_DIR / "data" / "silver" / "orders"

SILVER_PATH = BASE_DIR / "data" / "silver" / "payments"
QUARANTINE_PATH = BASE_DIR / "data" / "quarantine" / "payments"

spark = (
    SparkSession.builder
    .appName("ShopKart_Payment_Cleaning")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Read incoming payments
payments = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(INPUT_FILE))
)

# 2. Read valid Silver orders
orders = spark.read.parquet(str(ORDERS_PATH))

valid_order_ids = orders.select("order_id").distinct()

# 3. Identify duplicate payment IDs
window = Window.partitionBy("payment_id").orderBy("payment_id")

checked = payments.withColumn(
    "row_number",
    row_number().over(window)
)

# 4. Check whether each payment references a valid Silver order
checked = checked.join(
    valid_order_ids.withColumn(
        "order_exists",
        col("order_id").isNotNull()
    ),
    on="order_id",
    how="left"
)

# 5. Apply validation rules
checked = checked.withColumn(
    "rejection_reason",
    when(col("payment_id").isNull(), "MISSING_PAYMENT_ID")
    .when(col("row_number") > 1, "DUPLICATE_PAYMENT_ID")
    .when(col("order_exists").isNull(), "INVALID_ORDER_ID")
    .when(
        col("payment_method").isNull()
        | (trim(col("payment_method")) == ""),
        "MISSING_PAYMENT_METHOD"
    )
    .when(
        col("payment_amount").isNull()
        | (col("payment_amount") <= 0),
        "INVALID_PAYMENT_AMOUNT"
    )
    .when(
        col("payment_status").isNull()
        | (~col("payment_status").isin(
            "SUCCESS", "FAILED", "PENDING"
        )),
        "INVALID_PAYMENT_STATUS"
    )
)

# 6. Separate valid and rejected payments
silver_payments = (
    checked
    .filter(col("rejection_reason").isNull())
    .drop("row_number", "rejection_reason", "order_exists")
)

quarantined_payments = (
    checked
    .filter(col("rejection_reason").isNotNull())
    .drop("row_number", "order_exists")
)

# 7. Write Parquet outputs
silver_payments.write.mode("overwrite").parquet(str(SILVER_PATH))

quarantined_payments.write.mode("overwrite").parquet(
    str(QUARANTINE_PATH)
)

# 8. Report
print("\n========== PAYMENT CLEANING RESULTS ==========")

print("Incoming records:", payments.count())
print("Silver records:", silver_payments.count())
print("Quarantined records:", quarantined_payments.count())

print("\nQuarantine reasons:")

quarantined_payments.groupBy(
    "rejection_reason"
).count().show(truncate=False)

spark.stop()
