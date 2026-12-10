
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, round

BASE_DIR = Path(__file__).resolve().parents[2]

SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_PATH = BASE_DIR / "data" / "gold" / "gold_sales"

spark = (
    SparkSession.builder
    .appName("ShopKart_Gold_Sales_Build")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Read Silver datasets
orders = spark.read.parquet(str(SILVER_DIR / "orders"))
customers = spark.read.parquet(str(SILVER_DIR / "customers"))
products = spark.read.parquet(str(SILVER_DIR / "products"))
payments = spark.read.parquet(str(SILVER_DIR / "payments"))

# 2. Join Orders with Customers
gold_sales = orders.join(
    customers,
    on="customer_id",
    how="inner"
)

# 3. Join with Products
gold_sales = gold_sales.join(
    products,
    on="product_id",
    how="inner"
)

# 4. Join with Payments
gold_sales = gold_sales.join(
    payments,
    on="order_id",
    how="inner"
)

# 5. Select business-friendly columns and calculate metrics
gold_sales = gold_sales.select(
    col("order_id"),
    col("order_date"),
    col("customer_id"),
    col("customer_name"),
    col("city"),
    col("product_id"),
    col("product_name"),
    col("category"),
    col("quantity"),
    col("price"),
    round(col("quantity") * col("price"), 2).alias("gross_order_amount"),
    col("payment_id"),
    col("payment_method"),
    col("payment_status"),
    col("payment_amount"),
    round(
        when(
            col("payment_status") == "SUCCESS",
            col("payment_amount")
        ).otherwise(0),
        2
    ).alias("successful_payment_amount")
)

# 6. Save Gold dataset
gold_sales.write.mode("overwrite").parquet(str(GOLD_PATH))

# 7. Report results
print("\n========== GOLD SALES RESULTS ==========")

print("Gold records:", gold_sales.count())

print("\nGold schema:")
gold_sales.printSchema()

print("\nSample Gold records:")
gold_sales.show(10, truncate=False)

spark.stop()
