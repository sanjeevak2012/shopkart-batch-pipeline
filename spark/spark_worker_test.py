
import os
import sys

# Explicitly configure Python workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

print("Python:", sys.executable)

spark = (
    SparkSession.builder
    .appName("ShopKart_Worker_Diagnostic")
    .master("local[2]")
    .config("spark.python.worker.reuse", "false")
    .getOrCreate()
)

sc = spark.sparkContext

print("Spark version:", spark.version)

# Test 1: Execute Python code inside Spark workers
numbers = sc.parallelize([10, 20, 30, 40], 2)

result = numbers.map(lambda x: x * 2).collect()

print("RDD worker test:", result)

# Test 2: Execute a DataFrame operation
data = [
    (101, "Ravi", 45000),
    (102, "Priya", 55000),
    (103, "John", 60000),
]

df = spark.createDataFrame(
    data,
    ["employee_id", "name", "salary"]
)

df.show()

print("Total employees:", df.count())

print("SPARK WORKER TEST PASSED")

spark.stop()
