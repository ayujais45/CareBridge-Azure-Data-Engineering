
import json
from pathlib import Path
from datetime import datetime, date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, current_timestamp
from pyspark.sql.types import (
    StringType,
    DateType,
    TimestampType,
    LongType,
    DoubleType,
    IntegerType,
    BooleanType,
)

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]

SILVER_DIR = BASE_DIR / "data" / "validated" / "silver" / "billing"
CDC_FILE = BASE_DIR / "data" / "synthetic" / "cdc_changes.json"
TARGET_DIR = BASE_DIR / "data" / "curated" / "scd2" / "billing_history"

TARGET_DIR.parent.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. CREATE SPARK SESSION WITH DELTA
# --------------------------------------------------

builder = (
    SparkSession.builder
    .appName("CareBridge_CDC_SCD2_Processing")
    .master("local[*]")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


# --------------------------------------------------
# 3. HELPER FUNCTIONS
# --------------------------------------------------

def convert_value(value, data_type):
    """Convert incoming CDC values to the expected Spark type."""

    if value is None:
        return None

    if isinstance(data_type, DateType):
        if isinstance(value, date):
            return value
        return datetime.strptime(str(value)[:10], "%Y-%m-%d").date()

    if isinstance(data_type, TimestampType):
        if isinstance(value, datetime):
            return value
        return datetime.fromisoformat(str(value))

    if isinstance(data_type, LongType):
        return int(value)

    if isinstance(data_type, IntegerType):
        return int(value)

    if isinstance(data_type, DoubleType):
        return float(value)

    if isinstance(data_type, BooleanType):
        return bool(value)

    if isinstance(data_type, StringType):
        return str(value)

    return value


def create_version(record, sequence_id, deleted=False):
    """Create a new SCD Type 2 version with a consistent schema."""

    now = datetime.now()

    normalized = {}

    for field in billing_df.schema.fields:
        normalized[field.name] = convert_value(
            record.get(field.name),
            field.dataType
        )

    normalized["effective_from"] = now
    normalized["effective_to"] = None
    normalized["current_flag"] = True
    normalized["is_deleted"] = deleted
    normalized["last_sequence"] = int(sequence_id)

    return spark.createDataFrame(
        [normalized],
        schema=history_schema
    )


def get_current_record(record_id):
    """Return the current version for a billing ID."""

    rows = (
        history_df
        .filter(
            (col("bill_id") == record_id)
            & (col("current_flag") == True)
        )
        .collect()
    )

    return rows[0].asDict(recursive=True) if rows else None


def get_latest_record(record_id):
    """Return the latest version, including historical versions."""

    rows = (
        history_df
        .filter(col("bill_id") == record_id)
        .orderBy(col("last_sequence").desc())
        .limit(1)
        .collect()
    )

    return rows[0].asDict(recursive=True) if rows else None


# --------------------------------------------------
# 4. LOAD SILVER BILLING DATA
# --------------------------------------------------

print("\n===== CAREBRIDGE CDC AND SCD TYPE 2 STARTED =====")

if not SILVER_DIR.exists():
    raise FileNotFoundError(
        f"Silver billing Delta table not found: {SILVER_DIR}"
    )

billing_df = (
    spark.read
    .format("delta")
    .load(str(SILVER_DIR))
)

print("Silver billing records:", billing_df.count())


# --------------------------------------------------
# 5. DEFINE SCD2 SCHEMA
# --------------------------------------------------

history_schema = (
    billing_df.schema
    .add("effective_from", TimestampType(), True)
    .add("effective_to", TimestampType(), True)
    .add("current_flag", BooleanType(), True)
    .add("is_deleted", BooleanType(), True)
    .add("last_sequence", LongType(), True)
)


# --------------------------------------------------
# 6. INITIALIZE OR LOAD HISTORY TABLE
# --------------------------------------------------

if not TARGET_DIR.exists() or not any(TARGET_DIR.iterdir()):

    print("\nInitializing SCD2 billing history table...")

    initial_df = (
        billing_df
        .withColumn("effective_from", current_timestamp())
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("current_flag", lit(True))
        .withColumn("is_deleted", lit(False))
        .withColumn("last_sequence", lit(0).cast("long"))
    )

    (
        initial_df.write
        .format("delta")
        .mode("overwrite")
        .save(str(TARGET_DIR))
    )

    print("Initial SCD2 history created.")

else:
    print("\nExisting SCD2 table found.")


# --------------------------------------------------
# 7. READ AND STANDARDIZE EXISTING HISTORY
# --------------------------------------------------

history_df = (
    spark.read
    .format("delta")
    .load(str(TARGET_DIR))
)

print("Standardizing existing history schema...")

for field in history_schema.fields:

    if field.name not in history_df.columns:

        history_df = history_df.withColumn(
            field.name,
            F.lit(None).cast(field.dataType)
        )

    else:

        history_df = history_df.withColumn(
            field.name,
            col(field.name).cast(field.dataType)
        )

history_df = history_df.select(
    *[field.name for field in history_schema.fields]
)

(
    history_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(str(TARGET_DIR))
)

history_df = (
    spark.read
    .format("delta")
    .load(str(TARGET_DIR))
)

print("Existing history schema standardized.")


# --------------------------------------------------
# 8. LOAD CDC EVENTS
# --------------------------------------------------

with open(CDC_FILE, "r", encoding="utf-8") as file:
    cdc_events = json.load(file)

cdc_events = sorted(
    cdc_events,
    key=lambda event: int(event["sequence_id"])
)

print("\nCDC events received:", len(cdc_events))


# --------------------------------------------------
# 9. PROCESS CDC EVENTS
# --------------------------------------------------

for event in cdc_events:

    sequence = int(event["sequence_id"])
    operation = event["operation"].upper()
    record_id = event["record_id"]
    data = event.get("data", {})

    print(
        f"\nProcessing {operation}: {record_id}, "
        f"sequence={sequence}"
    )

    history_df = (
        spark.read
        .format("delta")
        .load(str(TARGET_DIR))
    )

    current_count = (
        history_df
        .filter(
            (col("bill_id") == record_id)
            & (col("current_flag") == True)
        )
        .count()
    )

    current_record = get_current_record(record_id)

    # Find the latest historical version even when no current
    # version exists, such as after a partially processed DELETE.
    old_record = current_record

    if old_record is None:
        old_record = get_latest_record(record_id)

    last_sequence = (
        int(old_record["last_sequence"])
        if old_record is not None
        else 0
    )

    # Replay and out-of-order protection
    if sequence <= last_sequence:

        print(
            f"SKIPPED: sequence {sequence} is not newer "
            f"than last processed sequence {last_sequence}."
        )

        continue

    # --------------------------------------------------
    # INSERT
    # --------------------------------------------------

    if operation == "INSERT":

        if current_record is not None:

            print("INSERT skipped: current record already exists.")
            continue

        if old_record is not None and old_record.get("is_deleted"):

            print("INSERT skipped: record has already been deleted.")
            continue

        new_record = data.copy()

        if "bill_id" not in new_record:
            new_record["bill_id"] = record_id

        new_version = create_version(
            new_record,
            sequence,
            deleted=False
        )

        (
            new_version.write
            .format("delta")
            .mode("append")
            .save(str(TARGET_DIR))
        )

        print("INSERT completed. New version created.")

    # --------------------------------------------------
    # UPDATE
    # --------------------------------------------------

    elif operation == "UPDATE":

        if current_record is None:

            print("UPDATE skipped: no current record exists.")
            continue

        updated_record = current_record.copy()
        updated_record.update(data)

        delta_table = DeltaTable.forPath(
            spark,
            str(TARGET_DIR)
        )

        delta_table.update(
            condition=(
                (col("bill_id") == record_id)
                & (col("current_flag") == True)
            ),
            set={
                "effective_to": current_timestamp(),
                "current_flag": lit(False)
            }
        )

        new_version = create_version(
            updated_record,
            sequence,
            deleted=False
        )

        (
            new_version.write
            .format("delta")
            .mode("append")
            .save(str(TARGET_DIR))
        )

        print("UPDATE completed. Previous version closed.")

    # --------------------------------------------------
    # DELETE
    # --------------------------------------------------

    elif operation == "DELETE":

        if old_record is None:

            print("DELETE skipped: no existing billing history found.")
            continue

        if current_count == 1:

            delta_table = DeltaTable.forPath(
                spark,
                str(TARGET_DIR)
            )

            delta_table.update(
                condition=(
                    (col("bill_id") == record_id)
                    & (col("current_flag") == True)
                ),
                set={
                    "effective_to": current_timestamp(),
                    "current_flag": lit(False)
                }
            )

        # Create a tombstone version to preserve delete history.
        tombstone_data = {
            field.name: old_record.get(field.name)
            for field in billing_df.schema.fields
        }

        tombstone = create_version(
            tombstone_data,
            sequence,
            deleted=True
        )

        (
            tombstone.write
            .format("delta")
            .mode("append")
            .save(str(TARGET_DIR))
        )

        print("DELETE completed. Tombstone version created.")

    else:

        print("Unknown CDC operation. Skipped:", operation)


# --------------------------------------------------
# 10. FINAL VALIDATION
# --------------------------------------------------

history_df = (
    spark.read
    .format("delta")
    .load(str(TARGET_DIR))
)

total_records = history_df.count()

current_records = history_df.filter(
    col("current_flag") == True
).count()

historical_records = history_df.filter(
    col("current_flag") == False
).count()

deleted_records = history_df.filter(
    (col("current_flag") == True)
    & (col("is_deleted") == True)
).count()

duplicate_current_keys = (
    history_df
    .filter(col("current_flag") == True)
    .groupBy("bill_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

print("\n========== SCD2 PROCESSING SUMMARY ==========")

print("Total history records:", total_records)
print("Current records:", current_records)
print("Historical records:", historical_records)
print("Current deleted records:", deleted_records)

if duplicate_current_keys == 0:
    print("Current uniqueness validation: PASS")
else:
    print("Current uniqueness validation: FAIL")
    print("Duplicate current keys:", duplicate_current_keys)

# Show the versions of the CDC test billing record
print("\n========== B006001 VERSION HISTORY ==========")

(
    history_df
    .filter(col("bill_id") == "B006001")
    .select(
        "bill_id",
        "gross_amount",
        "effective_from",
        "effective_to",
        "current_flag",
        "is_deleted",
        "last_sequence"
    )
    .orderBy("last_sequence")
    .show(truncate=False)
)

# Current active billing excludes deleted tombstones
active_billing = history_df.filter(
    (col("current_flag") == True)
    & (col("is_deleted") == False)
)

print(
    "\nCurrent active billing records:",
    active_billing.count()
)

print(
    "Current active billing amount:",
    active_billing
    .agg(F.sum("gross_amount").alias("total"))
    .first()["total"]
)

print("\n===== CAREBRIDGE CDC AND SCD TYPE 2 COMPLETED =====")

spark.stop()
