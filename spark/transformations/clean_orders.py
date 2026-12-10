
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, when, row_number, to_timestamp
)
from pyspark.sql.window import Window

BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = BASE_DIR / "data" / "incoming" / "orders.csv"
CUSTOMERS_PATH = BASE_DIR / "data" / "silver" / "customers"
PRODUCTS_PATH = BASE_DIR / "data" / "silver" / "products"

SILVER_PATH = BASE_DIR / "data" / "silver" / "orders"
QUARANTINE_PATH = BASE_DIR / "data" / "quarantine" / "orders"

spark = (
    SparkSession.builder
    .appName("ShopKart_Order_Cleaning")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Read incoming orders
orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(INPUT_FILE))
)

# 2. Read valid Silver customers and products
customers = spark.read.parquet(str(CUSTOMERS_PATH))
products = spark.read.parquet(str(PRODUCTS_PATH))

valid_customer_ids = customers.select("customer_id").distinct()
valid_product_ids = products.select("product_id").distinct()

# 3. Identify duplicate order IDs
window = Window.partitionBy("order_id").orderBy("order_id")

checked = orders.withColumn(
    "row_number",
    row_number().over(window)
)

# 4. Validate order fields and timestamp
checked = checked.withColumn(
    "parsed_order_date",
    to_timestamp(col("order_date"), "yyyy-MM-dd HH:mm:ss")
)

# 5. Check customer and product references
checked = checked.join(
    valid_customer_ids.withColumn("customer_exists", col("customer_id").isNotNull()),
    on="customer_id",
    how="left"
)

checked = checked.join(
    valid_product_ids.withColumn("product_exists", col("product_id").isNotNull()),
    on="product_id",
    how="left"
)

# 6. Assign one rejection reason per record
checked = checked.withColumn(
    "rejection_reason",
    when(col("order_id").isNull(), "MISSING_ORDER_ID")
    .when(col("row_number") > 1, "DUPLICATE_ORDER_ID")
    .when(col("customer_exists").isNull(), "INVALID_CUSTOMER_ID")
    .when(col("product_exists").isNull(), "INVALID_PRODUCT_ID")
    .when(col("parsed_order_date").isNull(), "INVALID_ORDER_DATE")
    .when(
        col("quantity").isNull() | (col("quantity") <= 0),
        "INVALID_QUANTITY"
    )
    .when(
        col("order_status").isNull()
        | (trim(col("order_status")) == "")
        | (~col("order_status").isin(
            "PENDING", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"
        )),
        "INVALID_ORDER_STATUS"
    )
)

# 7. Separate Silver and Quarantine
silver_orders = (
    checked
    .filter(col("rejection_reason").isNull())
    .drop(
        "row_number",
        "rejection_reason",
        "customer_exists",
        "product_exists",
        "parsed_order_date"
    )
    .withColumn(
        "order_date",
        to_timestamp(col("order_date"), "yyyy-MM-dd HH:mm:ss")
    )
)

quarantined_orders = (
    checked
    .filter(col("rejection_reason").isNotNull())
    .drop("row_number", "customer_exists", "product_exists")
)

# 8. Write Parquet outputs
silver_orders.write.mode("overwrite").parquet(str(SILVER_PATH))

quarantined_orders.write.mode("overwrite").parquet(
    str(QUARANTINE_PATH)
)

# 9. Report
print("\n========== ORDER CLEANING RESULTS ==========")

print("Incoming records:", orders.count())
print("Silver records:", silver_orders.count())
print("Quarantined records:", quarantined_orders.count())

print("\nQuarantine reasons:")

quarantined_orders.groupBy(
    "rejection_reason"
).count().show(truncate=False)

spark.stop()
