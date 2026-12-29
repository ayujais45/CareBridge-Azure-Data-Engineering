
# Test 5: Partial Pipeline Failure and Recovery

# Simulated storage layers
raw_data = []
silver_data = []
gold_data = []

# Source data
source_data = [
    {"order_id": 1001, "customer": "Pallavi", "amount": 500},
    {"order_id": 1002, "customer": "Riya", "amount": 700},
    {"order_id": 1003, "customer": "Priya", "amount": 900}
]

pipeline_run = 1

print("========== PIPELINE RUN 1 ==========")

# STEP 1: Raw ingestion
print("\nSTEP 1: RAW INGESTION")

raw_data.extend(source_data)

print("Raw ingestion successful.")
print("Raw record count:", len(raw_data))

# STEP 2: Inject failure during transformation
print("\nSTEP 2: SILVER TRANSFORMATION")

try:
    raise RuntimeError("Simulated Silver transformation failure")

except RuntimeError as error:
    print("PIPELINE FAILURE DETECTED!")
    print("Error:", error)

print("\nSTATUS AFTER FAILURE")
print("Raw records:", len(raw_data))
print("Silver records:", len(silver_data))
print("Gold records:", len(gold_data))

# Validate partial failure
assert len(raw_data) == 3
assert len(silver_data) == 0
assert len(gold_data) == 0

print("\nRaw layer preserved successfully.")
print("Gold layer is incomplete as expected.")

# STEP 3: Restart pipeline
pipeline_run += 1

print("\n========== PIPELINE RUN 2: RECOVERY ==========")

# Raw ingestion is skipped during recovery
print("\nSTEP 1: RAW INGESTION")
print("Raw data already landed.")
print("Skipping ingestion to prevent duplicate records.")
print("Raw record count:", len(raw_data))

# STEP 2: Silver transformation succeeds
print("\nSTEP 2: SILVER TRANSFORMATION")

silver_data = [
    {
        "order_id": row["order_id"],
        "customer": row["customer"],
        "amount": row["amount"],
        "quality_status": "VALID"
    }
    for row in raw_data
]

print("Silver transformation successful.")
print("Silver record count:", len(silver_data))

# STEP 3: Gold aggregation
print("\nSTEP 3: GOLD TRANSFORMATION")

gold_data = [
    {
        "total_orders": len(silver_data),
        "total_sales": sum(row["amount"] for row in silver_data)
    }
]

print("Gold transformation successful.")
print("Gold data:", gold_data)

# FINAL VALIDATION
print("\n========== FINAL VALIDATION ==========")

print("Pipeline run:", pipeline_run)
print("Raw record count:", len(raw_data))
print("Silver record count:", len(silver_data))
print("Gold record count:", len(gold_data))
print("Total orders:", gold_data[0]["total_orders"])
print("Total sales:", gold_data[0]["total_sales"])

assert len(raw_data) == 3
assert len(silver_data) == 3
assert len(gold_data) == 1

assert len({row["order_id"] for row in raw_data}) == 3
assert len({row["order_id"] for row in silver_data}) == 3

assert gold_data[0]["total_orders"] == 3
assert gold_data[0]["total_sales"] == 2100

print("\nVALIDATION PASSED")
print("Partial failure was detected.")
print("Raw data was preserved.")
print("Recovery did not duplicate raw records.")
print("Silver and Gold layers completed successfully.")
print("Pipeline recovered successfully.")
