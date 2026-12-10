
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when, row_number
from pyspark.sql.window import Window

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = BASE_DIR / "data" / "incoming" / "products.csv"
SILVER_PATH = BASE_DIR / "data" / "silver" / "products"
QUARANTINE_PATH = BASE_DIR / "data" / "quarantine" / "products"

spark = (
    SparkSession.builder
    .appName("ShopKart_Product_Cleaning")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(INPUT_FILE))
)

window = Window.partitionBy("product_id").orderBy("product_id")

checked = products.withColumn(
    "row_number",
    row_number().over(window)
)

checked = checked.withColumn(
    "rejection_reason",
    when(col("product_id").isNull(), "MISSING_PRODUCT_ID")
    .when(col("row_number") > 1, "DUPLICATE_PRODUCT_ID")
    .when(
        col("product_name").isNull()
        | (trim(col("product_name")) == ""),
        "MISSING_PRODUCT_NAME"
    )
    .when(
        col("category").isNull()
        | (trim(col("category")) == ""),
        "MISSING_CATEGORY"
    )
    .when(
        col("price").isNull() | (col("price") <= 0),
        "INVALID_PRODUCT_PRICE"
    )
)

silver_products = (
    checked
    .filter(col("rejection_reason").isNull())
    .drop("row_number", "rejection_reason")
)

quarantined_products = (
    checked
    .filter(col("rejection_reason").isNotNull())
    .drop("row_number")
)

silver_products.write.mode("overwrite").parquet(str(SILVER_PATH))

quarantined_products.write.mode("overwrite").parquet(
    str(QUARANTINE_PATH)
)

print("\n========== PRODUCT CLEANING RESULTS ==========")
print("Incoming records:", products.count())
print("Silver records:", silver_products.count())
print("Quarantined records:", quarantined_products.count())

print("\nQuarantine reasons:")
quarantined_products.groupBy("rejection_reason").count().show(
    truncate=False
)

spark.stop()
