
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name, lit
from delta import configure_spark_with_delta_pip

# Project root
ROOT = Path(__file__).resolve().parent.parent

SOURCE_DIR = ROOT / "data" / "synthetic"
BRONZE_DIR = ROOT / "data" / "landing" / "bronze"

# Spark and Delta Lake configuration
builder = (
    SparkSession.builder
    .appName("CareBridge-Bronze-Ingestion")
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

# Source CSV datasets
csv_datasets = [
    "patients",
    "appointments",
    "visits",
    "billing",
    "payments",
    "clinics"
]

print("\n===== CAREBRIDGE BRONZE INGESTION STARTED =====")

for dataset in csv_datasets:

    source_file = SOURCE_DIR / f"{dataset}.csv"
    output_path = BRONZE_DIR / dataset

    print(f"\nProcessing: {dataset}.csv")

    # Read source data without changing original column types
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(str(source_file))
    )

    # Add ingestion metadata
    df = (
        df
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_system", lit("CareBridge_Synthetic"))
    )

    # Save as Delta format
    df.write.format("delta").mode("overwrite").save(str(output_path))

    print("Records ingested:", df.count())
    print("Delta output:", output_path)

# Ingest CDC JSON as a raw Bronze dataset for Mission D
cdc_file = SOURCE_DIR / "cdc_changes.json"
cdc_output = BRONZE_DIR / "cdc_changes"

print("\nProcessing: cdc_changes.json")

cdc_df = spark.read.option("multiLine", "true").json(str(cdc_file))

cdc_df = (
    cdc_df
    .withColumn("_source_file", input_file_name())
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_system", lit("CareBridge_Synthetic"))
)

cdc_df.write.format("delta").mode("overwrite").save(str(cdc_output))

print("CDC records ingested:", cdc_df.count())
print("CDC Delta output:", cdc_output)

print("\n===== BRONZE INGESTION SUMMARY =====")

for dataset in csv_datasets + ["cdc_changes"]:
    path = str(BRONZE_DIR / dataset)
    count = spark.read.format("delta").load(path).count()
    print(f"{dataset}: {count} records")

print("\nBronze ingestion completed successfully!")

spark.stop()
