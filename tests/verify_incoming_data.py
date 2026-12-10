import csv
from pathlib import Path

folder = Path("data/incoming")

for file_path in folder.glob("*.csv"):
    with open(file_path, "r", encoding="utf-8", newline="") as file:
        reader = csv.reader(file)
        next(reader)  # Skip header
        count = sum(1 for row in reader)

    print(f"{file_path.name}: {count:,} records")