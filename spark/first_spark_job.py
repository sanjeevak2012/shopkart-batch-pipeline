
from pyspark.sql import SparkSession


# Create SparkSession
spark = (
    SparkSession.builder
    .appName("ShopKart_Batch_Pipeline")
    .master("local[*]")
    .getOrCreate()
)

# Display Spark version
print("Spark Version:", spark.version)

# Create sample data
data = [
    (101, "Ravi", 45000),
    (102, "Priya", 55000),
    (103, "John", 60000),
    (104, "Anita", 50000),
]

columns = ["employee_id", "name", "salary"]

# Create DataFrame
df = spark.createDataFrame(data, columns)

# Display data
df.show()

# Display schema
df.printSchema()

# Stop Spark
spark.stop()
