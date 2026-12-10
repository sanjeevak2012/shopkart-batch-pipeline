
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

BASE_DIR = Path(__file__).resolve().parents[1]

SILVER_DIR = BASE_DIR / "data" / "silver"
QUARANTINE_DIR = BASE_DIR / "data" / "quarantine"

spark = (
    SparkSession.builder
    .appName("ShopKart_Silver_Quality_Validation")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

datasets = {
    "customers": {
        "expected_count": 100000,
        "primary_key": "customer_id"
    },
    "products": {
        "expected_count": 20000,
        "primary_key": "product_id"
    },
    "orders": {
        "expected_count": 500000,
        "primary_key": "order_id"
    },
    "payments": {
        "expected_count": 500000,
        "primary_key": "payment_id"
    }
}

failed_checks = []

def check(condition, description):
    if condition:
        print(f"PASS: {description}")
    else:
        print(f"FAIL: {description}")
        failed_checks.append(description)


# 1. Read and validate each Silver dataset
silver_data = {}

print("\n========== SILVER DATASET VALIDATION ==========")

for name, config in datasets.items():

    path = SILVER_DIR / name

    try:
        df = spark.read.parquet(str(path))
        silver_data[name] = df

        actual_count = df.count()

        check(
            actual_count == config["expected_count"],
            f"{name}: expected {config['expected_count']} records, found {actual_count}"
        )

        null_key_count = df.filter(
            col(config["primary_key"]).isNull()
        ).count()

        check(
            null_key_count == 0,
            f"{name}: no NULL primary keys"
        )

        duplicate_count = (
            df.groupBy(config["primary_key"])
            .count()
            .filter(col("count") > 1)
            .count()
        )

        check(
            duplicate_count == 0,
            f"{name}: no duplicate primary keys"
        )

    except Exception as error:
        check(False, f"{name}: could not read or validate dataset: {error}")


# 2. Check mandatory text fields
text_checks = {
    "customers": ["customer_name", "email", "city"],
    "products": ["product_name", "category"],
    "payments": ["payment_method", "payment_status"]
}

print("\n========== NULL AND BLANK VALIDATION ==========")

for dataset_name, columns in text_checks.items():

    if dataset_name not in silver_data:
        continue

    df = silver_data[dataset_name]

    for column_name in columns:

        invalid_count = df.filter(
            col(column_name).isNull()
            | (trim(col(column_name)) == "")
        ).count()

        check(
            invalid_count == 0,
            f"{dataset_name}: {column_name} has no NULL or blank values"
        )


# 3. Validate positive numeric values
print("\n========== BUSINESS RULE VALIDATION ==========")

numeric_rules = {
    "products": ("price", 0),
    "orders": ("quantity", 0),
    "payments": ("payment_amount", 0)
}

for dataset_name, (column_name, minimum) in numeric_rules.items():

    if dataset_name not in silver_data:
        continue

    invalid_count = silver_data[dataset_name].filter(
        col(column_name).isNull() | (col(column_name) <= minimum)
    ).count()

    check(
        invalid_count == 0,
        f"{dataset_name}: {column_name} must be greater than {minimum}"
    )


# 4. Validate foreign-key relationships
print("\n========== REFERENTIAL INTEGRITY ==========")

if all(name in silver_data for name in ["orders", "customers", "products"]):

    invalid_customers = (
        silver_data["orders"]
        .select("customer_id")
        .join(
            silver_data["customers"].select("customer_id"),
            on="customer_id",
            how="left_anti"
        )
        .count()
    )

    check(
        invalid_customers == 0,
        "Orders: every customer_id exists in Silver Customers"
    )

    invalid_products = (
        silver_data["orders"]
        .select("product_id")
        .join(
            silver_data["products"].select("product_id"),
            on="product_id",
            how="left_anti"
        )
        .count()
    )

    check(
        invalid_products == 0,
        "Orders: every product_id exists in Silver Products"
    )

if all(name in silver_data for name in ["payments", "orders"]):

    invalid_orders = (
        silver_data["payments"]
        .select("order_id")
        .join(
            silver_data["orders"].select("order_id"),
            on="order_id",
            how="left_anti"
        )
        .count()
    )

    check(
        invalid_orders == 0,
        "Payments: every order_id exists in Silver Orders"
    )


# 5. Reconcile incoming, Silver and Quarantine counts
print("\n========== RECORD RECONCILIATION ==========")

incoming_counts = {
    "customers": 100002,
    "products": 20002,
    "orders": 500002,
    "payments": 500002
}

for name, incoming_count in incoming_counts.items():

    try:
        silver_count = spark.read.parquet(
            str(SILVER_DIR / name)
        ).count()

        quarantine_count = spark.read.parquet(
            str(QUARANTINE_DIR / name)
        ).count()

        check(
            incoming_count == silver_count + quarantine_count,
            f"{name}: incoming = Silver + Quarantine"
        )

    except Exception as error:
        check(False, f"{name}: reconciliation failed: {error}")


# 6. Final result
print("\n========== FINAL VALIDATION RESULT ==========")

if failed_checks:
    print(f"FAILED: {len(failed_checks)} validation checks")
    for failure in failed_checks:
        print("-", failure)

    spark.stop()
    raise RuntimeError("Silver layer quality validation FAILED")

else:
    print("SUCCESS: ALL SILVER LAYER VALIDATIONS PASSED")

spark.stop()
