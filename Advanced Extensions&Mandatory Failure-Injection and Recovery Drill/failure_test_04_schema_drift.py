
from datetime import date

# Expected source schema
expected_schema = {
    "patient_id",
    "patient_name",
    "city",
    "event_date"
}

# Incoming source data with schema drift:
# patient_name has been renamed to full_name
source_data = [
    {
        "patient_id": 101,
        "full_name": "Pallavi",
        "city": "Hyderabad",
        "event_date": date(2026, 3, 1)
    },
    {
        "patient_id": 102,
        "full_name": "Riya",
        "city": "Warangal",
        "event_date": date(2026, 3, 2)
    },
    {
        "patient_id": 103,
        "full_name": "Priya",
        "city": "Nizamabad",
        "event_date": date(2026, 3, 3)
    }
]

print("EXPECTED SCHEMA")
print(sorted(expected_schema))

# Get actual source schema
actual_schema = set(source_data[0].keys())

print("\nACTUAL SOURCE SCHEMA")
print(sorted(actual_schema))

# Detect schema drift
missing_columns = expected_schema - actual_schema
unexpected_columns = actual_schema - expected_schema

print("\nSCHEMA DRIFT DETECTION")

if missing_columns or unexpected_columns:
    print("SCHEMA DRIFT DETECTED!")

    print("Missing columns:", sorted(missing_columns))
    print("Unexpected columns:", sorted(unexpected_columns))
else:
    print("No schema drift detected.")

# Safe adaptation for known column rename
rename_mapping = {
    "full_name": "patient_name"
}

print("\nSCHEMA ADAPTATION")

adapted_data = []

for row in source_data:
    adapted_row = row.copy()

    for old_column, new_column in rename_mapping.items():
        if old_column in adapted_row:
            adapted_row[new_column] = adapted_row.pop(old_column)

    adapted_data.append(adapted_row)

# Validate adapted schema
adapted_schema = set(adapted_data[0].keys())

print("Adapted schema:", sorted(adapted_schema))

assert adapted_schema == expected_schema

print("Schema successfully adapted.")

# Display transformed records
print("\nADAPTED DATA")

for row in adapted_data:
    print(row)

# VALIDATION
print("\nVALIDATION")

print("Source records:", len(source_data))
print("Adapted records:", len(adapted_data))
print("Missing columns after adaptation:",
      sorted(expected_schema - adapted_schema))
print("Unexpected columns after adaptation:",
      sorted(adapted_schema - expected_schema))

assert len(source_data) == len(adapted_data)
assert all("patient_name" in row for row in adapted_data)
assert all("full_name" not in row for row in adapted_data)

assert adapted_data[0]["patient_name"] == "Pallavi"
assert adapted_data[1]["patient_name"] == "Riya"
assert adapted_data[2]["patient_name"] == "Priya"

print("\nVALIDATION PASSED")
print("Schema drift was detected.")
print("Renamed column was safely adapted.")
print("All source records were preserved.")
print("No unexpected columns remain.")
