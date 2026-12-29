
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, avg, sum as spark_sum
from delta import configure_spark_with_delta_pip

ROOT = Path(__file__).resolve().parent.parent
SILVER_DIR = ROOT / "data" / "validated" / "silver"
OUTPUT_DIR = ROOT / "data" / "curated" / "performance"

builder = (
    SparkSession.builder
    .appName("CareBridge-Spark-Performance-Analysis")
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

print("\n===== CAREBRIDGE SPARK PERFORMANCE ANALYSIS =====")

# Load Silver datasets
appointments = spark.read.format("delta").load(
    str(SILVER_DIR / "appointments")
)

billing = spark.read.format("delta").load(
    str(SILVER_DIR / "billing")
)

print("Appointment records:", appointments.count())
print("Billing records:", billing.count())

# Cache frequently used appointment data
appointments.cache()
appointments.count()

print("\n===== QUERY 1: BASIC AGGREGATION =====")

start = perf_counter()

basic_result = (
    appointments
    .groupBy("clinic_id")
    .agg(count("*").alias("appointment_count"))
)

basic_result.show()

basic_time = perf_counter() - start

print(f"Basic aggregation time: {basic_time:.3f} seconds")

print("\n===== QUERY 2: PARTITIONED AGGREGATION =====")

# Repartition by clinic_id before aggregation
partitioned_appointments = appointments.repartition("clinic_id")

start = perf_counter()

optimized_result = (
    partitioned_appointments
    .groupBy("clinic_id")
    .agg(count("*").alias("appointment_count"))
)

optimized_result.show()

optimized_time = perf_counter() - start

print(f"Partitioned aggregation time: {optimized_time:.3f} seconds")

print("\n===== QUERY 3: BILLING ANALYTICS =====")

billing_result = (
    billing
    .groupBy("clinic_id")
    .agg(
        count("*").alias("total_bills"),
        spark_sum("gross_amount").alias("gross_revenue"),
        avg("gross_amount").alias("average_bill")
    )
)

billing_result.show()

# Save a partitioned Delta output
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

(
    billing_result
    .write
    .format("delta")
    .mode("overwrite")
    .partitionBy("clinic_id")
    .save(str(OUTPUT_DIR / "billing_by_clinic"))
)

print("\nPartitioned Delta output saved.")

print("\n===== SPARK EXECUTION PLAN =====")
optimized_result.explain(mode="formatted")

print("\n===== PERFORMANCE SUMMARY =====")
print(f"Basic aggregation: {basic_time:.3f} seconds")
print(f"Partitioned aggregation: {optimized_time:.3f} seconds")

print("\nPerformance investigation completed successfully!")

appointments.unpersist()
spark.stop()
