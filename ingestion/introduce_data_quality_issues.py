
import csv
import shutil
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_DIR = BASE_DIR / "data" / "source"
INCOMING_DIR = BASE_DIR / "data" / "incoming"

INCOMING_DIR.mkdir(parents=True, exist_ok=True)


def append_bad_records(filename, bad_records):

    source_file = SOURCE_DIR / filename
    target_file = INCOMING_DIR / filename

    # Copy original data without changing it
    shutil.copy2(source_file, target_file)

    # Append intentional data-quality issues
    with open(target_file, "a", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)

        for record in bad_records:
            writer.writerow(record)

    print(f"Prepared: {filename}")


# 1. CUSTOMERS

with open(SOURCE_DIR / "customers.csv", encoding="utf-8") as file:
    first_customer = next(csv.reader(file))
    first_customer = next(csv.reader(file))

append_bad_records(
    "customers.csv",
    [
        first_customer,  # Exact duplicate
        [100001, "", "bad-email", "Hyderabad", "2025-01-01"]
    ]
)


# 2. PRODUCTS

with open(SOURCE_DIR / "products.csv", encoding="utf-8") as file:
    reader = csv.reader(file)
    next(reader)
    first_product = next(reader)

append_bad_records(
    "products.csv",
    [
        first_product,  # Exact duplicate
        [20001, "Invalid_Product", "Electronics", -500]
    ]
)


# 3. ORDERS

with open(SOURCE_DIR / "orders.csv", encoding="utf-8") as file:
    reader = csv.reader(file)
    next(reader)
    first_order = next(reader)

append_bad_records(
    "orders.csv",
    [
        first_order,  # Exact duplicate
        [500001, 999999, 1, "2026-99-99", -2, "DELIVERED"]
    ]
)


# 4. PAYMENTS

with open(SOURCE_DIR / "payments.csv", encoding="utf-8") as file:
    reader = csv.reader(file)
    next(reader)
    first_payment = next(reader)

append_bad_records(
    "payments.csv",
    [
        first_payment,  # Exact duplicate
        [500001, 999999, "", -500, "SUCCESS"]
    ]
)


print("\nData quality simulation completed!")
print("Original files remain unchanged.")
print("Incoming files are available in data/incoming/")
