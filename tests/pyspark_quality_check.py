
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    to_timestamp,
    when,
    sum as spark_sum
)


# ============================================================
# 1. CREATE SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("ShopKart_Data_Quality_Validation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ============================================================
# 2. DEFINE PROJECT AND DATA PATHS
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_PATH = PROJECT_ROOT / "data" / "incoming"

customers_file = DATA_PATH / "customers.csv"
products_file = DATA_PATH / "products.csv"
orders_file = DATA_PATH / "orders.csv"
payments_file = DATA_PATH / "payments.csv"
print("PROJECT ROOT:", PROJECT_ROOT)
print("DATA PATH:", DATA_PATH)
print("CUSTOMERS FILE:", customers_file)
print("PRODUCTS FILE:", products_file)
print("ORDERS FILE:", orders_file)
print("PAYMENTS FILE:", payments_file)

# ============================================================
# 3. CHECK FILE EXISTENCE
# ============================================================

files = [
    customers_file,
    products_file,
    orders_file,
    payments_file
]

for file in files:
    if not file.exists():
        raise FileNotFoundError(f"File not found: {file}")


# ============================================================
# 4. LOAD CSV DATASETS
# ============================================================

customers = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(customers_file))
)

products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(products_file))
)

orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(orders_file))
)

payments = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(payments_file))
)


# ============================================================
# 5. DATASET ROW COUNTS
# ============================================================

print("\n========== DATASET ROW COUNTS ==========")

print("CUSTOMERS:", customers.count())
print("PRODUCTS:", products.count())
print("ORDERS:", orders.count())
print("PAYMENTS:", payments.count())


# ============================================================
# 6. PRINT CUSTOMER SCHEMA
# ============================================================

print("\n========== CUSTOMER SCHEMA ==========")

customers.printSchema()


# ============================================================
# 7. FULL ROW DUPLICATE CHECK
# ============================================================

print("\n========== FULL ROW DUPLICATE CHECK ==========")

datasets = {
    "CUSTOMERS": customers,
    "PRODUCTS": products,
    "ORDERS": orders,
    "PAYMENTS": payments
}

for name, df in datasets.items():

    duplicate_count = (
        df.count() - df.dropDuplicates().count()
    )

    print(f"{name} duplicate rows:", duplicate_count)


# ============================================================
# 8. BUSINESS KEY DUPLICATE CHECK
# ============================================================

print("\n========== BUSINESS KEY DUPLICATE CHECK ==========")

business_keys = {
    "CUSTOMERS": (customers, "customer_id"),
    "PRODUCTS": (products, "product_id"),
    "ORDERS": (orders, "order_id"),
    "PAYMENTS": (payments, "payment_id")
}

for name, (df, key) in business_keys.items():

    duplicate_keys = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
    )

    print(f"\n{name} duplicate {key} values:")

    duplicate_keys.show(truncate=False)

    print(
        f"{name} duplicate key count:",
        duplicate_keys.count()
    )


# ============================================================
# 9. NULL AND BLANK VALUE CHECK
# ============================================================

print("\n========== NULL AND BLANK VALUE CHECK ==========")

for name, df in datasets.items():

    print(f"\n{name}:")

    missing_expressions = [
        spark_sum(
            when(
                col(column).isNull()
                | (trim(col(column).cast("string")) == ""),
                1
            ).otherwise(0)
        ).alias(column)
        for column in df.columns
    ]

    df.select(*missing_expressions).show(truncate=False)


# ============================================================
# 10. PRODUCT PRICE VALIDATION
# ============================================================

print("\n========== PRODUCT PRICE VALIDATION ==========")

invalid_products = products.filter(
    col("price").isNull()
    | (col("price") <= 0)
)

invalid_products.select(
    "product_id",
    "price"
).show(truncate=False)

print(
    "Invalid product price count:",
    invalid_products.count()
)


# ============================================================
# 11. ORDER QUANTITY VALIDATION
# ============================================================

print("\n========== ORDER QUANTITY VALIDATION ==========")

invalid_quantities = orders.filter(
    col("quantity").isNull()
    | (col("quantity") <= 0)
)

invalid_quantities.select(
    "order_id",
    "quantity"
).show(truncate=False)

print(
    "Invalid quantity count:",
    invalid_quantities.count()
)


# ============================================================
# 12. ORDER DATE VALIDATION
# ============================================================

print("\n========== ORDER DATE VALIDATION ==========")

orders_checked = orders.withColumn(
    "parsed_order_date",
    to_timestamp(
        col("order_date"),
        "yyyy-MM-dd HH:mm:ss"
    )
)

invalid_order_dates = orders_checked.filter(
    col("parsed_order_date").isNull()
)

invalid_order_dates.select(
    "order_id",
    "order_date",
    "parsed_order_date"
).show(truncate=False)

print(
    "Invalid order date count:",
    invalid_order_dates.count()
)


# ============================================================
# 13. INVESTIGATE ORDER ID 500001
# ============================================================

print("\n========== INVESTIGATE ORDER ID 500001 ==========")

orders.filter(
    col("order_id") == 500001
).show(truncate=False)


# ============================================================
# 14. CHECK NULL ORDER DATES
# ============================================================

print("\n========== NULL ORDER DATE CHECK ==========")

null_order_dates = orders.filter(
    col("order_date").isNull()
)

null_order_dates.select(
    "order_id",
    "order_date"
).show(truncate=False)

print(
    "Null order date count:",
    null_order_dates.count()
)


# ============================================================
# 15. CHECK BLANK ORDER DATES
# ============================================================

print("\n========== BLANK ORDER DATE CHECK ==========")

blank_order_dates = orders.filter(
    trim(col("order_date").cast("string")) == ""
)

blank_order_dates.select(
    "order_id",
    "order_date"
).show(truncate=False)

print(
    "Blank order date count:",
    blank_order_dates.count()
)


print("\n========== FOREIGN KEY VALIDATION ==========")

# Check orders with customers that do not exist
invalid_customer_orders = orders.join(
    customers.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

print("\nOrders with invalid customer IDs:")
invalid_customer_orders.select(
    "order_id",
    "customer_id"
).show(truncate=False)

print(
    "Invalid customer reference count:",
    invalid_customer_orders.count()
)


# Check orders with products that do not exist
invalid_product_orders = orders.join(
    products.select("product_id"),
    on="product_id",
    how="left_anti"
)

print("\nOrders with invalid product IDs:")
invalid_product_orders.select(
    "order_id",
    "product_id"
).show(truncate=False)

print(
    "Invalid product reference count:",
    invalid_product_orders.count()
)


print("\n========== PAYMENT FOREIGN KEY VALIDATION ==========")

invalid_payments = payments.join(
    orders.select("order_id"),
    on="order_id",
    how="left_anti"
)

print("\nPayments referencing nonexistent orders:")

invalid_payments.select(
    "payment_id",
    "order_id",
    "payment_amount",
    "payment_status"
).show(truncate=False)

print(
    "Invalid payment reference count:",
    invalid_payments.count()
)


print("\n========== PAYMENT BUSINESS VALIDATION ==========")

# 1. Invalid payment amounts
invalid_payment_amounts = payments.filter(
    col("payment_amount").isNull()
    | (col("payment_amount") <= 0)
)

print("\nInvalid payment amounts:")
invalid_payment_amounts.show(truncate=False)

print(
    "Invalid payment amount count:",
    invalid_payment_amounts.count()
)


# 2. Missing payment methods
invalid_payment_methods = payments.filter(
    col("payment_method").isNull()
    | (trim(col("payment_method")) == "")
)

print("\nMissing payment methods:")
invalid_payment_methods.show(truncate=False)

print(
    "Missing payment method count:",
    invalid_payment_methods.count()
)


# 3. Invalid payment statuses
valid_statuses = ["SUCCESS", "FAILED", "PENDING"]

invalid_payment_statuses = payments.filter(
    col("payment_status").isNull()
    | (~col("payment_status").isin(valid_statuses))
)

print("\nInvalid payment statuses:")
invalid_payment_statuses.show(truncate=False)

print(
    "Invalid payment status count:",
    invalid_payment_statuses.count()
)


# ============================================================
# 16. STOP SPARK SESSION
# ============================================================

spark.stop()

print("\n========== DATA QUALITY CHECKS COMPLETED ==========")
