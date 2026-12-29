
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from delta import configure_spark_with_delta_pip

ROOT = Path(__file__).resolve().parent.parent
SILVER = ROOT / "data" / "validated" / "silver"
GOLD = ROOT / "data" / "curated" / "gold"

builder = (
    SparkSession.builder
    .appName("CareBridge-Gold-Analytics")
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


def read_silver(name):
    return spark.read.format("delta").load(str(SILVER / name))


def save_gold(df, name):
    output = GOLD / name

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(str(output))
    )

    print(f"\nCreated Gold table: {name}")
    print("Records:", df.count())
    print("Location:", output)

    return df


print("\n===== CAREBRIDGE GOLD ANALYTICS STARTED =====")

# Read Silver datasets
appointments = read_silver("appointments")
billing = read_silver("billing")
payments = read_silver("payments")
clinics = read_silver("clinics")

# ------------------------------------------------
# 1. DAILY APPOINTMENT SUMMARY
# ------------------------------------------------

appointment_summary = (
    appointments
    .groupBy("appointment_date", "clinic_id", "status")
    .agg(
        F.countDistinct("appointment_id").alias("appointment_count"),
        F.countDistinct("patient_id").alias("unique_patients")
    )
)

appointment_summary = (
    appointment_summary
    .join(clinics.select("clinic_id", "clinic_name", "city"),
          "clinic_id", "left")
)

appointment_summary = save_gold(
    appointment_summary,
    "daily_appointment_summary"
)

print("\nSample appointment analytics:")
appointment_summary.show(10, truncate=False)

# ------------------------------------------------
# 2. CLINIC REVENUE SUMMARY
# ------------------------------------------------

billing_summary = (
    billing
    .withColumn(
        "net_amount",
        F.col("gross_amount") - F.col("discount")
    )
    .groupBy("clinic_id")
    .agg(
        F.countDistinct("bill_id").alias("total_bills"),
        F.round(F.sum("gross_amount"), 2).alias("gross_revenue"),
        F.round(F.sum("discount"), 2).alias("total_discount"),
        F.round(F.sum("net_amount"), 2).alias("net_revenue")
    )
)

clinic_revenue = (
    billing_summary
    .join(clinics.select("clinic_id", "clinic_name", "city"),
          "clinic_id", "left")
)

clinic_revenue = save_gold(
    clinic_revenue,
    "clinic_revenue_summary"
)

print("\nClinic revenue analytics:")
clinic_revenue.orderBy(
    F.desc("net_revenue")
).show(10, truncate=False)

# ------------------------------------------------
# 3. PAYMENT METHOD SUMMARY
# ------------------------------------------------

payment_summary = (
    payments
    .groupBy("payment_method")
    .agg(
        F.countDistinct("payment_id").alias("total_payments"),
        F.round(F.sum("payment_amount"), 2).alias("total_collected"),
        F.round(F.avg("payment_amount"), 2).alias("average_payment")
    )
    .orderBy(F.desc("total_collected"))
)

payment_summary = save_gold(
    payment_summary,
    "payment_method_summary"
)

print("\nPayment analytics:")
payment_summary.show(truncate=False)

# ------------------------------------------------
# FINAL GOLD SUMMARY
# ------------------------------------------------

print("\n===== GOLD LAYER VERIFICATION =====")

for name in [
    "daily_appointment_summary",
    "clinic_revenue_summary",
    "payment_method_summary"
]:
    path = str(GOLD / name)

    result = spark.read.format("delta").load(path)

    print(f"{name}: {result.count()} records")

print("\nGold analytics completed successfully!")

spark.stop()
