from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Configure Spark for local Windows execution
builder = (
    SparkSession.builder
    .appName("CareBridge-Delta-Test")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Sample billing data
data = [
    (1, "CLINIC001", 2500.0),
    (2, "CLINIC002", 3200.0),
    (3, "CLINIC001", 1800.0)
]

columns = ["bill_id", "clinic_id", "net_amount"]

df = spark.createDataFrame(data, columns)

# Save as a Delta Lake table
output_path = "data/curated/delta_test"

df.write.format("delta").mode("overwrite").save(output_path)

# Read the Delta table
delta_df = spark.read.format("delta").load(output_path)

print("\n===== CAREBRIDGE DELTA LAKE TEST =====")
delta_df.show()

print("Total Delta records:", delta_df.count())
print("Spark version:", spark.version)

# Verify Delta transaction log
log_path = Path(output_path) / "_delta_log"
print("Delta transaction log exists:", log_path.exists())

spark.stop()

print("\nDelta Lake test completed successfully!")