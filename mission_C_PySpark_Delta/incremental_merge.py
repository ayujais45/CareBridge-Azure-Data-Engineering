
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

# Project paths
ROOT = Path(__file__).resolve().parent.parent
SILVER_DIR = ROOT / "data" / "validated" / "silver"
INCREMENTAL_DIR = ROOT / "data" / "landing" / "incremental"
TARGET_DIR = INCREMENTAL_DIR / "appointments"

# Spark and Delta configuration
builder = (
    SparkSession.builder
    .appName("CareBridge-Incremental-MERGE")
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

print("\n===== CAREBRIDGE INCREMENTAL MERGE STARTED =====")

# Read the existing Silver appointments
source_path = str(SILVER_DIR / "appointments")
source_df = spark.read.format("delta").load(source_path)

print("Existing Silver records:", source_df.count())

# Create a small incremental batch:
# Update one existing appointment and insert one new appointment.
existing_record = source_df.limit(1)

update_batch = (
    existing_record
    .withColumn("status", lit("Completed"))
    .withColumn("_change_type", lit("UPDATE"))
    .withColumn("_processed_at", current_timestamp())
)

new_record = (
    existing_record
    .withColumn("appointment_id", lit("A_INCREMENTAL_001"))
    .withColumn("_change_type", lit("INSERT"))
    .withColumn("_processed_at", current_timestamp())
)

incremental_batch = update_batch.unionByName(
    new_record,
    allowMissingColumns=True
)

print("Incremental batch records:", incremental_batch.count())

# Initialize the Delta target on the first run
if not DeltaTable.isDeltaTable(spark, str(TARGET_DIR)):
    (
        source_df
        .write
        .format("delta")
        .mode("overwrite")
        .save(str(TARGET_DIR))
    )

# Perform Delta MERGE using appointment_id
target = DeltaTable.forPath(spark, str(TARGET_DIR))

(
    target.alias("target")
    .merge(
        incremental_batch.alias("source"),
        "target.appointment_id = source.appointment_id"
    )
    .whenMatchedUpdate(
        set={
            "status": "source.status"
        }
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# Verify the result
result_df = spark.read.format("delta").load(str(TARGET_DIR))

print("\n===== MERGE VERIFICATION =====")
print("Final records:", result_df.count())
print(
    "Inserted record:",
    result_df.filter(
        result_df.appointment_id == "A_INCREMENTAL_001"
    ).count()
)
print(
    "Updated Completed records:",
    result_df.filter(
        result_df.status == "Completed"
    ).count()
)

print("\nIncremental Delta MERGE completed successfully!")

spark.stop()
