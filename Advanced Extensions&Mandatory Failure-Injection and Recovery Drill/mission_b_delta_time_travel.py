
# Extension B: Delta Time Travel Simulation
# Local simulation of Delta Lake versioning and restore

import copy

# Simulated Delta table history
table_versions = {}

# Version 0: Initial table
version = 0

table_data = [
    {"order_id": 101, "customer": "Pallavi", "amount": 500},
    {"order_id": 102, "customer": "Riya", "amount": 700}
]

table_versions[version] = copy.deepcopy(table_data)

print("VERSION 0 - INITIAL TABLE")
print(table_versions[0])


# Version 1: Insert a new order
version = 1

table_data.append(
    {"order_id": 103, "customer": "Priya", "amount": 900}
)

table_versions[version] = copy.deepcopy(table_data)

print("\nVERSION 1 - AFTER INSERT")
print(table_versions[1])


# Version 2: Update an order amount
version = 2

for row in table_data:
    if row["order_id"] == 101:
        row["amount"] = 600

table_versions[version] = copy.deepcopy(table_data)

print("\nVERSION 2 - AFTER UPDATE")
print(table_versions[2])


# TIME TRAVEL: Read an older version
print("\n========== TIME TRAVEL ==========")

historical_version = 1

historical_data = table_versions[historical_version]

print(f"Reading table at version {historical_version}")
print(historical_data)

assert historical_data[0]["amount"] == 500
assert len(historical_data) == 3

print("Historical version inspection successful.")


# RESTORE: Restore version 1 data
print("\n========== RESTORE ==========")

restore_version = 1

table_data = copy.deepcopy(table_versions[restore_version])

# Restore creates a NEW version, not deletion of history
version = 3

table_versions[version] = copy.deepcopy(table_data)

print(f"Restored data from version {restore_version}")
print(f"New table version: {version}")
print(table_versions[version])


# VALIDATION
print("\n========== VALIDATION ==========")

print("Available versions:", sorted(table_versions.keys()))
print("Current version:", version)
print("Current record count:", len(table_versions[version]))

assert sorted(table_versions.keys()) == [0, 1, 2, 3]
assert len(table_versions[3]) == 3
assert table_versions[3][0]["amount"] == 500
assert table_versions[3][2]["customer"] == "Priya"

print("\nVALIDATION PASSED")
print("Previous version inspected successfully.")
print("Restore completed successfully.")
print("Restore created a new version.")
print("Historical versions are preserved in this simulation.")


# RETENTION LIMITATIONS
print("\n========== RETENTION LIMITATIONS ==========")

print("1. Time travel depends on retained historical data and transaction logs.")
print("2. VACUUM can remove old data files after the retention period.")
print("3. Once required files are deleted, older versions may not be readable.")
print("4. Retention duration must be configured based on recovery needs.")
print("5. This script simulates Delta versioning using Python snapshots.")
print("6. It does not create a real Delta Lake table.")
