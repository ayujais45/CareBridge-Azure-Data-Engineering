
# DAY 08 - FAILURE TEST 1
# Faulty Watermark Advance and Recovery

source_data = [
    {"id": 101, "name": "Pallavi", "amount": 500},
    {"id": 102, "name": "Riya", "amount": 700},
    {"id": 103, "name": "Priya", "amount": 900},
]

# Last successfully committed watermark
committed_watermark = 100

# Simulated target table
target = {}

print("=" * 60)
print("FAILURE TEST 1: WATERMARK FAILURE")
print("=" * 60)

# --------------------------------------------------
# FIRST RUN: Faulty watermark advancement
# --------------------------------------------------

print("\nFIRST RUN: Fault injection")

batch = [
    row for row in source_data
    if row["id"] > committed_watermark
]

previous_watermark = committed_watermark

# BUG: Watermark advances BEFORE batch succeeds
committed_watermark = max(row["id"] for row in batch)

print("FAULT: Watermark advanced to:", committed_watermark)

try:
    for row in batch:
        if row["id"] == 102:
            raise Exception("Injected failure at record 102")

        target[row["id"]] = row

    print("Batch Status: SUCCESS")

except Exception as e:
    print("Batch Status: FAILED")
    print("Error:", e)

    print("Incorrect watermark:", committed_watermark)
    print("Previous committed watermark:", previous_watermark)

# --------------------------------------------------
# RECOVERY: Restore safe watermark and replay
# --------------------------------------------------

print("\nRECOVERY STARTED")

# Recover from the last valid committed watermark
committed_watermark = previous_watermark

print("Watermark restored to:", committed_watermark)

recovery_batch = [
    row for row in source_data
    if row["id"] > committed_watermark
]

for row in recovery_batch:
    # Idempotent write using business key
    target[row["id"]] = row

# Advance watermark only after successful recovery
committed_watermark = max(
    row["id"] for row in recovery_batch
)

print("Recovery Status: SUCCESS")
print("Committed Watermark:", committed_watermark)

# --------------------------------------------------
# VALIDATION
# --------------------------------------------------

print("\nFINAL TARGET RECORDS")

for record in sorted(target.values(), key=lambda x: x["id"]):
    print(record)

print("\nTotal Target Records:", len(target))

assert len(target) == 3
assert committed_watermark == 103
assert set(target.keys()) == {101, 102, 103}

print("\nVALIDATION PASSED")
print("Faulty watermark advancement was detected.")
print("Watermark was restored to the last valid checkpoint.")
print("All source records were recovered without skipping.")
