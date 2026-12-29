
import time

# Sample dataset
data = [
    {"order_id": 1, "amount": 100},
    {"order_id": 2, "amount": 200},
    {"order_id": 3, "amount": 300},
    {"order_id": 4, "amount": 400},
    {"order_id": 5, "amount": 500},
    {"order_id": 6, "amount": 600},
    {"order_id": 7, "amount": 700},
    {"order_id": 8, "amount": 800},
    {"order_id": 9, "amount": 900},
    {"order_id": 10, "amount": 1000}
]

# Simulate full reload
start_time = time.time()

full_reload_rows = []
for row in data:
    full_reload_rows.append(row)

full_reload_runtime = time.time() - start_time
full_reload_processed = len(full_reload_rows)

# Simulate incremental processing
start_time = time.time()

# Only new or changed records are processed
incremental_data = data[-2:]

incremental_rows = []
for row in incremental_data:
    incremental_rows.append(row)

incremental_runtime = time.time() - start_time
incremental_processed = len(incremental_rows)

# Calculate improvement
rows_saved = full_reload_processed - incremental_processed

if full_reload_runtime > 0:
    runtime_improvement = (
        (full_reload_runtime - incremental_runtime)
        / full_reload_runtime
    ) * 100
else:
    runtime_improvement = 0

print("=" * 50)
print("COST AND PERFORMANCE COMPARISON")
print("=" * 50)

print("\nFULL RELOAD")
print(f"Rows processed : {full_reload_processed}")
print(f"Runtime        : {full_reload_runtime:.6f} seconds")

print("\nINCREMENTAL PROCESSING")
print(f"Rows processed : {incremental_processed}")
print(f"Runtime        : {incremental_runtime:.6f} seconds")

print("\nCOMPARISON")
print(f"Rows saved     : {rows_saved}")
print(f"Runtime improvement : {runtime_improvement:.2f}%")

assert full_reload_processed == 10
assert incremental_processed == 2
assert rows_saved == 8

print("\nVALIDATION PASSED")
print("Incremental processing processed fewer rows.")
print("This is a local performance simulation.")
