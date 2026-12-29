
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CareBridge-Day08")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.local.ip", "127.0.0.1")
    .getOrCreate()
)

data = [
    (1, "CLINIC001", 2500.0),
    (2, "CLINIC002", 3200.0),
    (3, "CLINIC001", 1800.0)
]

columns = ["bill_id", "clinic_id", "net_amount"]

df = spark.createDataFrame(data, columns)

print("\n===== CAREBRIDGE SPARK TEST =====")

df.show()

print("Total billing records:", df.count())

spark.stop()

print("\nSpark test completed successfully!")
