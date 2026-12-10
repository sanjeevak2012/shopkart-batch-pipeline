
import pandas as pd
from pathlib import Path

SOURCE_DIR = Path("data/source")

files = [
    "customers.csv",
    "products.csv",
    "orders.csv",
    "payments.csv"
]

for filename in files:

    print("\n" + "=" * 60)
    print("DATASET:", filename)
    print("=" * 60)

    df = pd.read_csv(SOURCE_DIR / filename)

    print("\nTotal records:", len(df))

    print("\nColumn names:")
    print(df.columns.tolist())

    print("\nData types:")
    print(df.dtypes)

    print("\nMissing values:")
    print(df.isnull().sum())

    print("\nDuplicate rows:")
    print(df.duplicated().sum())

    print("\nSample records:")
    print(df.head(3))
