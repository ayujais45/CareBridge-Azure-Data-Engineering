
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from delta import configure_spark_with_delta_pip


# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

ROOT = Path(__file__).resolve().parent.parent

BRONZE = ROOT / "data" / "landing" / "bronze"
SILVER = ROOT / "data" / "validated" / "silver"
QUARANTINE = ROOT / "data" / "validated" / "quarantine"

SILVER.mkdir(parents=True, exist_ok=True)
QUARANTINE.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. SPARK SESSION WITH DELTA LAKE
# --------------------------------------------------

builder = (
    SparkSession.builder
    .appName("CareBridge-Silver-Transformation")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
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
# 3. READ BRONZE DELTA TABLE
# --------------------------------------------------

def read_bronze(name):
    return (
        spark.read
        .format("delta")
        .load(str(BRONZE / name))
    )


# --------------------------------------------------
# 4. REMOVE DUPLICATE RECORDS
# --------------------------------------------------

def deduplicate(df, primary_key):

    columns = [c for c in df.columns if c != primary_key]

    window = (
        Window.partitionBy(primary_key)
        .orderBy(
            *[F.col(c).asc_nulls_last() for c in columns]
        )
    )

    return (
        df.withColumn(
            "_row_number",
            F.row_number().over(window)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


# --------------------------------------------------
# 5. FOREIGN KEY VALIDATION
# --------------------------------------------------


def add_fk_flag(df, foreign_key, reference_df, reference_key, flag):

    # Mark records that successfully match a reference key
    reference = (
        reference_df
        .select(
            F.col(reference_key).alias("_reference_key")
        )
        .distinct()
        .withColumn("_matched", F.lit(True))
    )

    # A missing match means the foreign key is invalid
    return (
        df.join(
            reference,
            df[foreign_key] == reference["_reference_key"],
            "left"
        )
        .withColumn(
            flag,
            F.col("_matched").isNull()
        )
        .drop("_reference_key", "_matched")
    )


    # Rename the reference key to prevent dropping
    # the original foreign key from the main DataFrame.

    reference = (
        reference_df
        .select(
            F.col(reference_key).alias("_reference_key")
        )
        .distinct()
        .withColumn(flag, F.lit(True))
    )

    return (
        df.join(
            reference,
            df[foreign_key] == reference["_reference_key"],
            "left"
        )
        .drop("_reference_key")
        .withColumn(
            flag,
            F.coalesce(F.col(flag), F.lit(False))
        )
    )


# --------------------------------------------------
# 6. DATASET PROCESSING AND VALIDATION
# --------------------------------------------------

def process_dataset(
    name,
    primary_key,
    type_conversions,
    basic_checks,
    foreign_keys=None
):

    print(f"\nProcessing {name}...")

    # Read Bronze data
    raw = read_bronze(name)

    original_count = raw.count()

    # Deduplicate
    df = deduplicate(raw, primary_key)

    deduplicated_count = df.count()

    # Standardize data types
    for column, expression in type_conversions.items():

        df = df.withColumn(
            column,
            F.expr(expression)
        )

    # Prepare validation reasons
    reason_columns = [
        F.when(condition, F.lit(reason))
        for reason, condition in basic_checks
    ]

    # Validate foreign keys
    foreign_keys = foreign_keys or []

    for foreign_key, reference_df, reference_key in foreign_keys:

        flag = f"_missing_{foreign_key}"

        df = add_fk_flag(
            df,
            foreign_key,
            reference_df,
            reference_key,
            flag
        )

        reason_columns.append(
            F.when(
                F.col(flag),
                F.lit(f"Invalid reference: {foreign_key}")
            )
        )

    # Combine rejection reasons
    df = df.withColumn(
        "_rejection_reason",
        F.concat_ws(";", *reason_columns)
    )

    flag_columns = [
        f"_missing_{fk[0]}" for fk in foreign_keys
    ]

    # Separate rejected records
    rejected = (
        df.filter(F.col("_rejection_reason") != "")
        .drop(*flag_columns)
    )

    # Separate accepted records
    accepted = (
        df.filter(F.col("_rejection_reason") == "")
        .drop(
            "_rejection_reason",
            *flag_columns
        )
    )

    accepted_count = accepted.count()
    rejected_count = rejected.count()

    # --------------------------------------------------
    # WRITE SILVER DELTA TABLE
    # --------------------------------------------------

    (
        accepted.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(SILVER / name))
    )

    # --------------------------------------------------
    # WRITE QUARANTINE DELTA TABLE
    # --------------------------------------------------

    (
        rejected.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(QUARANTINE / name))
    )

    # Dataset summary
    print("Original records:", original_count)
    print("After deduplication:", deduplicated_count)
    print("Accepted Silver records:", accepted_count)
    print("Quarantined records:", rejected_count)

    return accepted


# --------------------------------------------------
# 7. MAIN SILVER TRANSFORMATION PIPELINE
# --------------------------------------------------

print("\n===== CAREBRIDGE SILVER TRANSFORMATION STARTED =====")


# 1. CLINICS
clinics = process_dataset(
    "clinics",
    "clinic_id",
    {},
    [
        ("Missing clinic ID", F.col("clinic_id").isNull()),
        ("Missing clinic name", F.col("clinic_name").isNull()),
        ("Missing city", F.col("city").isNull())
    ]
)


# 2. PATIENTS
patients = process_dataset(
    "patients",
    "patient_id",
    {
        "age": "try_cast(age AS INT)"
    },
    [
        ("Missing patient ID", F.col("patient_id").isNull()),

        (
            "Invalid age",
            F.col("age").isNull()
            | (F.col("age") < 0)
            | (F.col("age") > 120)
        ),

        (
            "Invalid gender",
            F.col("gender").isNull()
            | ~F.col("gender").isin(
                "Female", "Male", "Other"
            )
        )
    ],
    [
        ("clinic_id", clinics, "clinic_id")
    ]
)


# 3. APPOINTMENTS
appointments = process_dataset(
    "appointments",
    "appointment_id",
    {
        "appointment_date": "try_cast(appointment_date AS DATE)"
    },
    [
        ("Missing appointment ID", F.col("appointment_id").isNull()),

        (
            "Invalid appointment date",
            F.col("appointment_date").isNull()
        ),

        (
            "Invalid appointment status",
            F.col("status").isNull()
            | ~F.col("status").isin(
                "Scheduled",
                "Completed",
                "Cancelled",
                "No-Show"
            )
        )
    ],
    [
        ("patient_id", patients, "patient_id"),
        ("clinic_id", clinics, "clinic_id")
    ]
)


# 4. VISITS
visits = process_dataset(
    "visits",
    "visit_id",
    {
        "visit_date": "try_cast(visit_date AS DATE)"
    },
    [
        ("Missing visit ID", F.col("visit_id").isNull()),

        (
            "Invalid visit date",
            F.col("visit_date").isNull()
        )
    ],
    [
        ("appointment_id", appointments, "appointment_id"),
        ("patient_id", patients, "patient_id"),
        ("clinic_id", clinics, "clinic_id")
    ]
)


# 5. BILLING
billing = process_dataset(
    "billing",
    "bill_id",
    {
        "bill_date": "try_cast(bill_date AS DATE)",
        "gross_amount": "try_cast(gross_amount AS DOUBLE)",
        "discount": "try_cast(discount AS DOUBLE)"
    },
    [
        ("Missing bill ID", F.col("bill_id").isNull()),

        (
            "Invalid bill date",
            F.col("bill_date").isNull()
        ),

        (
            "Invalid gross amount",
            F.col("gross_amount").isNull()
            | (F.col("gross_amount") < 0)
        ),

        (
            "Invalid discount",
            F.col("discount").isNull()
            | (F.col("discount") < 0)
            | (F.col("discount") > F.col("gross_amount"))
        )
    ],
    [
        ("visit_id", visits, "visit_id"),
        ("patient_id", patients, "patient_id"),
        ("clinic_id", clinics, "clinic_id")
    ]
)


# 6. PAYMENTS
payments = process_dataset(
    "payments",
    "payment_id",
    {
        "payment_date": "try_cast(payment_date AS DATE)",
        "payment_amount": "try_cast(payment_amount AS DOUBLE)"
    },
    [
        ("Missing payment ID", F.col("payment_id").isNull()),

        (
            "Invalid payment date",
            F.col("payment_date").isNull()
        ),

        (
            "Invalid payment amount",
            F.col("payment_amount").isNull()
            | (F.col("payment_amount") < 0)
        )
    ],
    [
        ("bill_id", billing, "bill_id")
    ]
)


# --------------------------------------------------
# 8. FINAL SILVER AND QUARANTINE SUMMARY
# --------------------------------------------------

print("\n===== SILVER LAYER SUMMARY =====")

for name in [
    "clinics",
    "patients",
    "appointments",
    "visits",
    "billing",
    "payments"
]:

    silver_path = str(SILVER / name)
    quarantine_path = str(QUARANTINE / name)

    valid_count = (
        spark.read
        .format("delta")
        .load(silver_path)
        .count()
    )

    rejected_count = (
        spark.read
        .format("delta")
        .load(quarantine_path)
        .count()
    )

    print(
        f"{name}: Silver={valid_count}, "
        f"Quarantined={rejected_count}"
    )


print("\nSilver transformation completed successfully!")

spark.stop()
