
# Extension D: Local File Optimization Simulation

import csv
import os
import time
import random

RAW_DIR = "data/optimization/raw"
OPTIMIZED_DIR = "data/optimization/optimized"

os.makedirs(RAW_DIR, exist_ok=True)
os.makedirs(OPTIMIZED_DIR, exist_ok=True)

TOTAL_RECORDS = 1000
RECORDS_PER_FILE = 100

print("========== GENERATING SMALL FILES ==========")

# Generate 10 small files
for file_number in range(10):
    file_path = os.path.join(
        RAW_DIR, f"orders_part_{file_number}.csv"
    )

    with open(file_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["order_id", "customer_id", "amount"]
        )
        writer.writeheader()

        for index in range(RECORDS_PER_FILE):
            order_id = file_number * RECORDS_PER_FILE + index + 1

            writer.writerow({
                "order_id": order_id,
                "customer_id": random.randint(1, 100),
                "amount": random.randint(100, 1000)
            })

print("Raw files created:", len(os.listdir(RAW_DIR)))


# Measure raw file processing
start_time = time.perf_counter()

raw_records = []

for filename in os.listdir(RAW_DIR):
    file_path = os.path.join(RAW_DIR, filename)

    with open(file_path, "r", encoding="utf-8") as file:
        raw_records.extend(list(csv.DictReader(file)))

raw_runtime = time.perf_counter() - start_time

print("\nRAW DATA")
print("Files:", len(os.listdir(RAW_DIR)))
print("Rows:", len(raw_records))
print("Runtime:", round(raw_runtime, 6), "seconds")


# Simulate optimization:
# Combine all small files into fewer larger files
start_time = time.perf_counter()

for filename in os.listdir(OPTIMIZED_DIR):
    os.remove(os.path.join(OPTIMIZED_DIR, filename))

optimized_records = sorted(
    raw_records,
    key=lambda row: int(row["customer_id"])
)

OUTPUT_RECORDS_PER_FILE = 500

for file_number in range(2):
    start_index = file_number * OUTPUT_RECORDS_PER_FILE
    end_index = start_index + OUTPUT_RECORDS_PER_FILE

    chunk = optimized_records[start_index:end_index]

    output_file = os.path.join(
        OPTIMIZED_DIR,
        f"optimized_part_{file_number}.csv"
    )

    with open(
        output_file, "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["order_id", "customer_id", "amount"]
        )
        writer.writeheader()
        writer.writerows(chunk)

optimization_runtime = time.perf_counter() - start_time


# Measure optimized data
optimized_file_count = len(os.listdir(OPTIMIZED_DIR))

optimized_read_start = time.perf_counter()

optimized_data = []

for filename in os.listdir(OPTIMIZED_DIR):
    file_path = os.path.join(OPTIMIZED_DIR, filename)

    with open(file_path, "r", encoding="utf-8") as file:
        optimized_data.extend(list(csv.DictReader(file)))

optimized_read_runtime = time.perf_counter() - optimized_read_start

print("\nOPTIMIZED DATA")
print("Files:", optimized_file_count)
print("Rows:", len(optimized_data))
print("Optimization runtime:", round(optimization_runtime, 6), "seconds")
print("Read runtime:", round(optimized_read_runtime, 6), "seconds")


# VALIDATION
print("\n========== VALIDATION ==========")

print("Files before optimization:", len(os.listdir(RAW_DIR)))
print("Files after optimization:", optimized_file_count)
print("Rows before optimization:", len(raw_records))
print("Rows after optimization:", len(optimized_data))

assert len(raw_records) == TOTAL_RECORDS
assert len(optimized_data) == TOTAL_RECORDS
assert len(os.listdir(RAW_DIR)) == 10
assert optimized_file_count == 2

raw_ids = {row["order_id"] for row in raw_records}
optimized_ids = {row["order_id"] for row in optimized_data}

assert raw_ids == optimized_ids

print("\nVALIDATION PASSED")
print("Small files were combined.")
print("File count reduced from 10 to 2.")
print("All 1000 rows preserved.")
print("Customer-based sorting was applied.")
print("Local file optimization simulation completed.")
