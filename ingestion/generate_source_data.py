
import csv
import random
from pathlib import Path
from datetime import datetime, timedelta
from faker import Faker

# ------------------------------------------------
# CONFIGURATION
# ------------------------------------------------

fake = Faker("en_IN")
random.seed(42)
Faker.seed(42)

BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = BASE_DIR / "data" / "source"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

CUSTOMER_COUNT = 100_000
PRODUCT_COUNT = 20_000
ORDER_COUNT = 500_000
BATCH_SIZE = 10_000

CATEGORIES = [
    "Electronics",
    "Fashion",
    "Home Appliances",
    "Books",
    "Sports",
    "Beauty",
    "Groceries"
]

CITIES = [
    "Hyderabad",
    "Bangalore",
    "Mumbai",
    "Delhi",
    "Chennai",
    "Pune",
    "Kolkata",
    "Ahmedabad"
]

ORDER_STATUSES = [
    "DELIVERED",
    "SHIPPED",
    "PROCESSING",
    "CANCELLED"
]

PAYMENT_METHODS = [
    "UPI",
    "CREDIT_CARD",
    "DEBIT_CARD",
    "NET_BANKING",
    "COD"
]

PAYMENT_STATUSES = [
    "SUCCESS",
    "SUCCESS",
    "SUCCESS",
    "FAILED",
    "PENDING"
]


# ------------------------------------------------
# HELPER FUNCTION
# ------------------------------------------------

def write_csv(filename, headers, records):
    file_path = OUTPUT_DIR / filename

    with open(file_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(headers)

        for record in records:
            writer.writerow(record)

    print(f"Created: {file_path}")


# ------------------------------------------------
# 1. GENERATE CUSTOMERS
# ------------------------------------------------

def generate_customers():
    def records():
        for customer_id in range(1, CUSTOMER_COUNT + 1):
            yield [
                customer_id,
                fake.name(),
                fake.email(),
                random.choice(CITIES),
                fake.date_between(
                    start_date="-3y",
                    end_date="today"
                )
            ]

    write_csv(
        "customers.csv",
        [
            "customer_id",
            "customer_name",
            "email",
            "city",
            "registration_date"
        ],
        records()
    )


# ------------------------------------------------
# 2. GENERATE PRODUCTS
# ------------------------------------------------

def generate_products():
    def records():
        for product_id in range(1, PRODUCT_COUNT + 1):
            yield [
                product_id,
                f"Product_{product_id}",
                random.choice(CATEGORIES),
                round(random.uniform(100, 100000), 2)
            ]

    write_csv(
        "products.csv",
        [
            "product_id",
            "product_name",
            "category",
            "price"
        ],
        records()
    )


# ------------------------------------------------
# 3. GENERATE ORDERS
# ------------------------------------------------

def generate_orders():
    def records():
        for order_id in range(1, ORDER_COUNT + 1):
            yield [
                order_id,
                random.randint(1, CUSTOMER_COUNT),
                random.randint(1, PRODUCT_COUNT),
                fake.date_time_between(
                    start_date="-1y",
                    end_date="now"
                ),
                random.randint(1, 5),
                random.choice(ORDER_STATUSES)
            ]

    write_csv(
        "orders.csv",
        [
            "order_id",
            "customer_id",
            "product_id",
            "order_date",
            "quantity",
            "order_status"
        ],
        records()
    )


# ------------------------------------------------
# 4. GENERATE PAYMENTS
# ------------------------------------------------

def generate_payments():
    def records():
        for payment_id in range(1, ORDER_COUNT + 1):
            yield [
                payment_id,
                payment_id,
                random.choice(PAYMENT_METHODS),
                round(random.uniform(100, 100000), 2),
                random.choice(PAYMENT_STATUSES)
            ]

    write_csv(
        "payments.csv",
        [
            "payment_id",
            "order_id",
            "payment_method",
            "payment_amount",
            "payment_status"
        ],
        records()
    )


# ------------------------------------------------
# MAIN EXECUTION
# ------------------------------------------------

if __name__ == "__main__":

    start_time = datetime.now()

    print("Starting ShopKart data generation...")

    generate_customers()
    generate_products()
    generate_orders()
    generate_payments()

    end_time = datetime.now()

    print("\nAll datasets generated successfully!")

    print("Total records:", 
          CUSTOMER_COUNT + PRODUCT_COUNT + ORDER_COUNT * 2)

    print("Execution time:", end_time - start_time)
