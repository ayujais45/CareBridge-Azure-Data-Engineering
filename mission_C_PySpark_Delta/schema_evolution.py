
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from delta import configure_spark_with_delta_pip

ROOT = Path(__file__).resolve().parent.parent
TABLE_DIR = ROOT / "data" / "landing" / "incremental" / "schema_test"

builder = (
    SparkSession.builder
    .appName("CareBridge-Delta-Schema-Evolution")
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
spark.sparkContext.setLogLevel("ERROR")

print("\n===== DELTA SCHEMA ENFORCEMENT TEST =====")

# Create an initial Delta table
initial_data = [
    ("A1001", "Scheduled"),
    ("A1002", "Completed")
]

initial_df = spark.createDataFrame(
    initial_data,
    ["appointment_id", "status"]
)

(
    initial_df.write
    .format("delta")
    .mode("overwrite")
    .save(str(TABLE_DIR))
)

print("Initial table created.")
print("Initial columns:", spark.read.format("delta").load(str(TABLE_DIR)).columns)

# Attempt to write an unexpected column without schema evolution
print("\nTesting schema enforcement...")

invalid_df = spark.createDataFrame(
    [("A1003", "Scheduled", "Bengaluru")],
    ["appointment_id", "status", "city"]
)

try:
    (
        invalid_df.write
        .format("delta")
        .mode("append")
        .save(str(TABLE_DIR))
    )
    print("WARNING: Unexpected schema write was accepted.")
except Exception:
    print("PASS: Delta rejected the unexpected schema.")

# Enable schema evolution and append the new column
print("\nTesting schema evolution...")

(
    invalid_df.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .save(str(TABLE_DIR))
)

# Verify evolved schema and records
final_df = spark.read.format("delta").load(str(TABLE_DIR))

print("\n===== SCHEMA EVOLUTION VERIFICATION =====")
print("Final columns:", final_df.columns)
print("Total records:", final_df.count())

final_df.show(truncate=False)

if "city" in final_df.columns and final_df.count() == 3:
    print("PASS: Schema evolution completed successfully.")
else:
    print("FAIL: Schema evolution verification failed.")

spark.stop()
