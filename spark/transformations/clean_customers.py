
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when, row_number
from pyspark.sql.window import Window

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = BASE_DIR / "data" / "incoming" / "customers.csv"
SILVER_PATH = BASE_DIR / "data" / "silver" / "customers"
QUARANTINE_PATH = BASE_DIR / "data" / "quarantine" / "customers"

spark = (
    SparkSession.builder
    .appName("ShopKart_Customer_Cleaning")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Read incoming customers
customers = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(INPUT_FILE))
)

# 2. Assign a row number to each customer ID
window = Window.partitionBy("customer_id").orderBy("customer_id")

checked = customers.withColumn(
    "row_number",
    row_number().over(window)
)

# 3. Apply validation rules
checked = checked.withColumn(
    "rejection_reason",
    when(col("customer_id").isNull(), "MISSING_CUSTOMER_ID")
    .when(
        col("row_number") > 1,
        "DUPLICATE_CUSTOMER_ID"
    )
    .when(
        col("customer_name").isNull()
        | (trim(col("customer_name")) == ""),
        "MISSING_CUSTOMER_NAME"
    )
    .when(
        col("email").isNull()
        | (trim(col("email")) == ""),
        "MISSING_EMAIL"
    )
    .when(
        ~col("email").rlike(
            r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
        ),
        "INVALID_EMAIL"
    )
)

# 4. Separate valid and rejected records
silver_customers = (
    checked
    .filter(col("rejection_reason").isNull())
    .drop("row_number", "rejection_reason")
)

quarantined_customers = (
    checked
    .filter(col("rejection_reason").isNotNull())
    .drop("row_number")
)

# 5. Save outputs
silver_customers.write.mode("overwrite").parquet(str(SILVER_PATH))

quarantined_customers.write.mode("overwrite").parquet(
    str(QUARANTINE_PATH)
)

# 6. Report
print("\n========== CUSTOMER CLEANING RESULTS ==========")

print("Incoming records:", customers.count())
print("Silver records:", silver_customers.count())
print("Quarantined records:", quarantined_customers.count())

print("\nQuarantine reasons:")

quarantined_customers.groupBy(
    "rejection_reason"
).count().show(truncate=False)

spark.stop()
