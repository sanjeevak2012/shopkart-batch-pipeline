
import os
import tempfile
from pathlib import Path

from google.cloud import storage
from pyspark.sql import SparkSession  # pyright: ignore[reportMissingImports]
from pyspark.sql import functions as F  # pyright: ignore[reportMissingImports]
from pyspark.sql.window import Window  # pyright: ignore[reportMissingImports]


# ============================================================
# 1. CONFIGURATION
# ============================================================

PROJECT_ID = "data-engineering-b55"
BUCKET_NAME = "shopkart-data-pipeline-raw-20261117"

BRONZE_PREFIX = "bronze"
SILVER_PREFIX = "silver_v2"
QUARANTINE_PREFIX = "integration_test/quarantine"

DATASETS = ["customers", "products", "orders", "payments"]

ORDER_STATUSES = [
    "PENDING", "PROCESSING", "SHIPPED",
    "DELIVERED", "CANCELLED"
]

PAYMENT_STATUSES = ["SUCCESS", "FAILED", "PENDING"]


# ============================================================
# 2. INITIALIZE CLIENTS AND SPARK
# ============================================================

import google.auth

SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]

credentials, project = google.auth.default(scopes=SCOPES)

storage_client = storage.Client(
    project=PROJECT_ID,
    credentials=credentials
)

bucket = storage_client.bucket(BUCKET_NAME)

spark = (
    SparkSession.builder
    .appName("ShopKart-Unified-Silver-Pipeline")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 3. COMMON FUNCTIONS
# ============================================================

def download_bronze(dataset, local_path):
    """Download one Bronze CSV file from GCS."""

    blob_name = f"{BRONZE_PREFIX}/{dataset}/{dataset}.csv"
    blob = bucket.blob(blob_name)

    if not blob.exists():
        raise FileNotFoundError(
            f"Bronze file not found: gs://{BUCKET_NAME}/{blob_name}"
        )

    blob.download_to_filename(str(local_path))

    print(f"Downloaded {dataset}: {local_path}")


def read_bronze(local_path):
    """Read CSV columns as strings for safe validation."""

    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .csv(str(local_path))
    )


def normalize_strings(df):
    """Trim whitespace and convert blank strings to null."""

    for name in df.columns:
        df = df.withColumn(
            name,
            F.when(
                F.trim(F.col(name)) == "",
                F.lit(None)
            ).otherwise(F.trim(F.col(name)))
        )

    return df


def add_duplicate_detection(df, id_column):
    """
    Identify duplicate IDs deterministically.

    Hash ordering provides stable selection when duplicate
    records have different values. Identical duplicates
    are interchangeable.
    """

    raw_columns = df.columns

    df = (
        df
        .withColumn(
            "_typed_id",
            F.expr(f"try_cast(`{id_column}` AS INT)")
        )
        .withColumn(
            "_row_hash",
            F.sha2(
                F.to_json(
                    F.struct(*[F.col(c) for c in raw_columns])
                ),
                256
            )
        )
    )

    window = (
        Window
        .partitionBy("_typed_id")
        .orderBy(F.col("_row_hash").asc())
    )

    return df.withColumn(
        "_row_number",
        F.row_number().over(window)
    )


def save_parquet(df, local_path):
    """Write a Spark DataFrame as local Parquet."""

    (
        df.coalesce(4)
        .write
        .mode("overwrite")
        .parquet(str(local_path))
    )


def upload_parquet(local_path, gcs_prefix):
    """Upload Parquet files from a local Spark output folder."""

    # Clear only the dedicated integration-test output prefix.
    for blob in bucket.list_blobs(prefix=gcs_prefix + "/"):
        blob.delete()

    uploaded = 0

    for root, _, files in os.walk(local_path):
        for filename in files:
            if not filename.endswith(".parquet"):
                continue

            full_path = Path(root) / filename
            relative_path = full_path.relative_to(local_path)

            blob_name = f"{gcs_prefix}/{relative_path.as_posix()}"

            bucket.blob(blob_name).upload_from_filename(
                str(full_path)
            )

            uploaded += 1

    if uploaded == 0:
        raise RuntimeError(
            f"No Parquet files found in {local_path}"
        )

    print(
        f"Uploaded {uploaded} Parquet files to "
        f"gs://{BUCKET_NAME}/{gcs_prefix}/"
    )


def split_valid_and_rejected(df, raw_columns, dataset):
    """Separate valid records and rejected records."""

    valid = df.filter(
        F.col("rejection_reason").isNull()
    )

    rejected = (
        df.filter(F.col("rejection_reason").isNotNull())
        .select(
            *[F.col(c) for c in raw_columns],
            F.col("rejection_reason"),
            F.lit(dataset).alias("dataset")
        )
    )

    return valid, rejected


# ============================================================
# 4. CUSTOMERS
# ============================================================

def clean_customers(source):

    source = normalize_strings(source)
    raw_columns = source.columns

    df = add_duplicate_detection(source, "customer_id")

    df = (
        df
        .withColumn(
            "_customer_id",
            F.expr("try_cast(customer_id AS INT)")
        )
        .withColumn(
            "_registration_date",
            F.to_date("registration_date", "yyyy-MM-dd")
        )
    )

    email_pattern = (
        r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+"
        r"@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+$"
    )

    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("_customer_id").isNull(),
            "MISSING_CUSTOMER_ID"
        )
        .when(
            F.col("_row_number") > 1,
            "DUPLICATE_CUSTOMER_ID"
        )
        .when(
            F.col("customer_name").isNull(),
            "MISSING_CUSTOMER_NAME"
        )
        .when(
            F.col("email").isNull(),
            "MISSING_EMAIL"
        )
        .when(
            ~F.col("email").rlike(email_pattern),
            "INVALID_EMAIL"
        )
        .when(
            F.col("city").isNull(),
            "MISSING_CITY"
        )
        .when(
            F.col("_registration_date").isNull(),
            "INVALID_REGISTRATION_DATE"
        )
    )

    valid, rejected = split_valid_and_rejected(
        df, raw_columns, "customers"
    )

    valid = valid.select(
        F.col("_customer_id").alias("customer_id"),
        "customer_name",
        "email",
        "city",
        F.col("_registration_date").alias("registration_date")
    )

    return valid, rejected


# ============================================================
# 5. PRODUCTS
# ============================================================

def clean_products(source):

    source = normalize_strings(source)
    raw_columns = source.columns

    df = add_duplicate_detection(source, "product_id")

    df = (
        df
        .withColumn(
            "_product_id",
            F.expr("try_cast(product_id AS INT)")
        )
        .withColumn(
            "_price",
            F.expr("try_cast(price AS DOUBLE)")
        )
    )

    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("_product_id").isNull(),
            "MISSING_PRODUCT_ID"
        )
        .when(
            F.col("_row_number") > 1,
            "DUPLICATE_PRODUCT_ID"
        )
        .when(
            F.col("product_name").isNull(),
            "MISSING_PRODUCT_NAME"
        )
        .when(
            F.col("category").isNull(),
            "MISSING_CATEGORY"
        )
        .when(
            F.col("_price").isNull() | (F.col("_price") <= 0),
            "INVALID_PRODUCT_PRICE"
        )
    )

    valid, rejected = split_valid_and_rejected(
        df, raw_columns, "products"
    )

    valid = valid.select(
        F.col("_product_id").alias("product_id"),
        "product_name",
        "category",
        F.col("_price").alias("price")
    )

    return valid, rejected


# ============================================================
# 6. ORDERS
# ============================================================

def clean_orders(source, customers, products):

    source = normalize_strings(source)
    raw_columns = source.columns

    df = add_duplicate_detection(source, "order_id")

    df = (
        df
        .withColumn(
            "_order_id",
            F.expr("try_cast(order_id AS INT)")
        )
        .withColumn(
            "_customer_id",
            F.expr("try_cast(customer_id AS INT)")
        )
        .withColumn(
            "_product_id",
            F.expr("try_cast(product_id AS INT)")
        )
        .withColumn(
            "_quantity",
            F.expr("try_cast(quantity AS INT)")
        )
        .withColumn(
            "_order_date",
            F.to_timestamp(
                "order_date",
                "yyyy-MM-dd HH:mm:ss"
            )
        )
        .withColumn(
            "_order_status",
            F.upper(F.trim(F.col("order_status")))
        )
    )

    customer_ids = (
        customers
        .select(
            F.col("customer_id").alias("_valid_customer_id")
        )
        .distinct()
    )

    product_ids = (
        products
        .select(
            F.col("product_id").alias("_valid_product_id")
        )
        .distinct()
    )

    df = (
        df
        .join(
            customer_ids,
            F.col("_customer_id") == F.col("_valid_customer_id"),
            "left"
        )
        .join(
            product_ids,
            F.col("_product_id") == F.col("_valid_product_id"),
            "left"
        )
    )

    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("_order_id").isNull(),
            "MISSING_ORDER_ID"
        )
        .when(
            F.col("_row_number") > 1,
            "DUPLICATE_ORDER_ID"
        )
        .when(
            F.col("_valid_customer_id").isNull(),
            "INVALID_CUSTOMER_ID"
        )
        .when(
            F.col("_valid_product_id").isNull(),
            "INVALID_PRODUCT_ID"
        )
        .when(
            F.col("_order_date").isNull(),
            "INVALID_ORDER_DATE"
        )
        .when(
            F.col("_quantity").isNull() | (F.col("_quantity") <= 0),
            "INVALID_QUANTITY"
        )
        .when(
            F.col("_order_status").isNull()
            | (~F.col("_order_status").isin(*ORDER_STATUSES)),
            "INVALID_ORDER_STATUS"
        )
    )

    valid, rejected = split_valid_and_rejected(
        df, raw_columns, "orders"
    )

    valid = valid.select(
        F.col("_order_id").alias("order_id"),
        F.col("_customer_id").alias("customer_id"),
        F.col("_product_id").alias("product_id"),
        F.col("_order_date").alias("order_date"),
        F.col("_quantity").alias("quantity"),
        F.col("_order_status").alias("order_status")
    )

    return valid, rejected


# ============================================================
# 7. PAYMENTS
# ============================================================

def clean_payments(source, orders):

    source = normalize_strings(source)
    raw_columns = source.columns

    df = add_duplicate_detection(source, "payment_id")

    df = (
        df
        .withColumn(
            "_payment_id",
            F.expr("try_cast(payment_id AS INT)")
        )
        .withColumn(
            "_order_id",
            F.expr("try_cast(order_id AS INT)")
        )
        .withColumn(
            "_payment_amount",
            F.expr("try_cast(payment_amount AS DOUBLE)")
        )
        .withColumn(
            "_payment_status",
            F.upper(F.trim(F.col("payment_status")))
        )
        .withColumn(
            "_payment_method",
            F.upper(F.trim(F.col("payment_method")))
        )
    )

    valid_order_ids = (
        orders
        .select(
            F.col("order_id").alias("_valid_order_id")
        )
        .distinct()
    )

    df = df.join(
        valid_order_ids,
        F.col("_order_id") == F.col("_valid_order_id"),
        "left"
    )

    df = df.withColumn(
        "rejection_reason",
        F.when(
            F.col("_payment_id").isNull(),
            "MISSING_PAYMENT_ID"
        )
        .when(
            F.col("_row_number") > 1,
            "DUPLICATE_PAYMENT_ID"
        )
        .when(
            F.col("_valid_order_id").isNull(),
            "INVALID_ORDER_ID"
        )
        .when(
            F.col("_payment_method").isNull(),
            "MISSING_PAYMENT_METHOD"
        )
        .when(
            F.col("_payment_amount").isNull()
            | (F.col("_payment_amount") <= 0),
            "INVALID_PAYMENT_AMOUNT"
        )
        .when(
            F.col("_payment_status").isNull()
            | (~F.col("_payment_status").isin(*PAYMENT_STATUSES)),
            "INVALID_PAYMENT_STATUS"
        )
    )

    valid, rejected = split_valid_and_rejected(
        df, raw_columns, "payments"
    )

    valid = valid.select(
        F.col("_payment_id").alias("payment_id"),
        F.col("_order_id").alias("order_id"),
        F.col("_payment_method").alias("payment_method"),
        F.col("_payment_amount").alias("payment_amount"),
        F.col("_payment_status").alias("payment_status")
    )

    return valid, rejected


# ============================================================
# 8. MAIN PIPELINE
# ============================================================

def main():

    with tempfile.TemporaryDirectory(
        prefix="shopkart_silver_"
    ) as temp_dir:

        temp_dir = Path(temp_dir)

        print("\n========== BRONZE DOWNLOAD ==========")

        sources = {}

        for dataset in DATASETS:

            local_csv = temp_dir / f"{dataset}.csv"

            download_bronze(dataset, local_csv)

            sources[dataset] = read_bronze(local_csv).cache()

            print(
                f"{dataset} Bronze rows: "
                f"{sources[dataset].count():,}"
            )

        print("\n========== SILVER TRANSFORMATION ==========")

        customers, rejected_customers = clean_customers(
            sources["customers"]
        )

        products, rejected_products = clean_products(
            sources["products"]
        )

        # Materialize cleaned parent datasets before FK checks.
        customers = customers.cache()
        products = products.cache()

        customers.count()
        products.count()

        orders, rejected_orders = clean_orders(
            sources["orders"],
            customers,
            products
        )

        orders = orders.cache()
        orders.count()

        payments, rejected_payments = clean_payments(
            sources["payments"],
            orders
        )

        results = {
            "customers": (customers, rejected_customers),
            "products": (products, rejected_products),
            "orders": (orders, rejected_orders),
            "payments": (payments, rejected_payments)
        }

        print("\n========== VALIDATION SUMMARY ==========")

        total_bronze = 0
        total_silver = 0
        total_quarantine = 0

        for dataset, (valid, rejected) in results.items():

            bronze_count = sources[dataset].count()
            silver_count = valid.count()
            quarantine_count = rejected.count()

            total_bronze += bronze_count
            total_silver += silver_count
            total_quarantine += quarantine_count

            print(
                f"{dataset.upper():12} | "
                f"Bronze: {bronze_count:>9,} | "
                f"Silver: {silver_count:>9,} | "
                f"Quarantine: {quarantine_count:>5,}"
            )

            if bronze_count != silver_count + quarantine_count:
                raise RuntimeError(
                    f"Reconciliation failed for {dataset}"
                )

        print("-" * 75)

        print(f"TOTAL BRONZE:     {total_bronze:,}")
        print(f"TOTAL SILVER:     {total_silver:,}")
        print(f"TOTAL QUARANTINE: {total_quarantine:,}")

        if total_bronze != total_silver + total_quarantine:
            raise RuntimeError("Overall reconciliation failed")

        print("\n========== WRITE SILVER PARQUET ==========")

        for dataset, (valid, rejected) in results.items():

            silver_local = temp_dir / "output" / "silver" / dataset
            quarantine_local = (
                temp_dir / "output" / "quarantine" / dataset
            )

            save_parquet(valid, silver_local)
            save_parquet(rejected, quarantine_local)

            upload_parquet(
                silver_local,
                f"{SILVER_PREFIX}/{dataset}"
            )

            upload_parquet(
                quarantine_local,
                f"{QUARANTINE_PREFIX}/{dataset}"
            )

        print("\n========== PIPELINE COMPLETED ==========")
        print("Bronze download: SUCCESS")
        print("Silver transformation: SUCCESS")
        print("Quarantine separation: SUCCESS")
        print("Row reconciliation: SUCCESS")
        print("GCS upload: SUCCESS")

        for dataset, (valid, rejected) in results.items():
            valid.unpersist()
            sources[dataset].unpersist()


if __name__ == "__main__":

    try:
        main()
    finally:
        spark.stop()
