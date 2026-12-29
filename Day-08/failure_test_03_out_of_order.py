
from datetime import date

# Initial SCD Type 2 dimension record
dimension = [
    {
        "patient_id": 101,
        "patient_name": "Pallavi",
        "city": "Hyderabad",
        "source_sequence": 5,
        "effective_from": date(2026, 1, 1),
        "effective_to": None,
        "current_flag": True
    }
]

# CDC events: newer event arrives first, older event arrives later
cdc_events = [
    {
        "event_id": "CDC-020",
        "patient_id": 101,
        "patient_name": "Pallavi",
        "city": "Warangal",
        "source_sequence": 20,
        "effective_date": date(2026, 3, 1)
    },
    {
        "event_id": "CDC-010",
        "patient_id": 101,
        "patient_name": "Pallavi",
        "city": "Nizamabad",
        "source_sequence": 10,
        "effective_date": date(2026, 2, 1)
    }
]

print("INITIAL DIMENSION")
for record in dimension:
    print(record)

print("\nPROCESSING CDC EVENTS")

for event in cdc_events:
    print(f"\nIncoming event: {event['event_id']}")
    print(f"Incoming city: {event['city']}")
    print(f"Incoming sequence: {event['source_sequence']}")

    current_record = next(
        record for record in dimension
        if record["patient_id"] == event["patient_id"]
        and record["current_flag"] is True
    )

    current_sequence = current_record["source_sequence"]

    print(f"Current sequence: {current_sequence}")

    if event["source_sequence"] > current_sequence:
        print("Newer event detected. Updating dimension.")

        # Close the previous current record
        current_record["effective_to"] = event["effective_date"]
        current_record["current_flag"] = False

        # Insert new current record
        new_record = {
            "patient_id": event["patient_id"],
            "patient_name": event["patient_name"],
            "city": event["city"],
            "source_sequence": event["source_sequence"],
            "effective_from": event["effective_date"],
            "effective_to": None,
            "current_flag": True
        }

        dimension.append(new_record)

        print("Update applied successfully.")

    else:
        print("STALE EVENT DETECTED.")
        print("Older event rejected. Dimension unchanged.")

print("\nFINAL DIMENSION HISTORY")

for record in dimension:
    print(record)

# VALIDATION
current_records = [
    record for record in dimension
    if record["current_flag"] is True
]

historical_records = [
    record for record in dimension
    if record["current_flag"] is False
]

print("\nVALIDATION")
print("Total dimension records:", len(dimension))
print("Historical records:", len(historical_records))
print("Current records:", len(current_records))

print("Historical city:", historical_records[-1]["city"])
print("Final current city:", current_records[0]["city"])
print("Final source sequence:", current_records[0]["source_sequence"])

# Assertions
assert len(dimension) == 2
assert len(current_records) == 1
assert len(historical_records) == 1

assert historical_records[0]["city"] == "Hyderabad"
assert current_records[0]["city"] == "Warangal"
assert current_records[0]["source_sequence"] == 20

assert current_records[0]["effective_to"] is None
assert historical_records[0]["effective_to"] == date(2026, 3, 1)

print("\nVALIDATION PASSED")
print("Older CDC event was rejected.")
print("Exactly one current dimension record exists.")
print("Historical dimension state is preserved.")
print("SCD Type 2 history is correct.")
