
# DAY 08 - FAILURE TEST 2
# Duplicate CDC Delivery
# SCD Type 2 Historical Dimension

from datetime import date

# --------------------------------------------------
# INITIAL PATIENT DIMENSION
# --------------------------------------------------

patient_dimension = [
    {
        "patient_id": 101,
        "patient_name": "Pallavi",
        "city": "Hyderabad",
        "effective_from": date(2026, 1, 1),
        "effective_to": None,
        "current_flag": True
    }
]

# Track processed CDC events for idempotency
processed_events = set()

# --------------------------------------------------
# CDC UPDATE EVENT
# --------------------------------------------------

cdc_event = {
    "event_id": "CDC-001",
    "patient_id": 101,
    "patient_name": "Pallavi",
    "city": "Warangal",
    "source_sequence": 2,
    "event_timestamp": date(2026, 2, 1)
}

print("=" * 60)
print("FAILURE TEST 2: DUPLICATE CDC DELIVERY")
print("=" * 60)


# --------------------------------------------------
# CDC PROCESSING FUNCTION
# --------------------------------------------------

def process_cdc_event(event):

    event_id = event["event_id"]

    # Check duplicate delivery
    if event_id in processed_events:
        print(f"Duplicate event detected: {event_id}")
        print("Event skipped - no dimension changes.")
        return

    patient_id = event["patient_id"]

    # Find current dimension record
    current_record = next(
        (
            record for record in patient_dimension
            if record["patient_id"] == patient_id
            and record["current_flag"] is True
        ),
        None
    )

    if current_record is None:
        print("No current dimension record found.")
        return

    # Close the existing historical record
    current_record["effective_to"] = event["event_timestamp"]
    current_record["current_flag"] = False

    # Insert new current dimension record
    new_record = {
        "patient_id": event["patient_id"],
        "patient_name": event["patient_name"],
        "city": event["city"],
        "effective_from": event["event_timestamp"],
        "effective_to": None,
        "current_flag": True
    }

    patient_dimension.append(new_record)

    # Mark event as processed
    processed_events.add(event_id)

    print(f"CDC event processed successfully: {event_id}")


# --------------------------------------------------
# FIRST DELIVERY
# --------------------------------------------------

print("\nFIRST DELIVERY")

process_cdc_event(cdc_event)

print("Dimension records:", len(patient_dimension))


# --------------------------------------------------
# SECOND DELIVERY - REPLAY SAME EVENT
# --------------------------------------------------

print("\nSECOND DELIVERY - DUPLICATE REPLAY")

process_cdc_event(cdc_event)

print("Dimension records:", len(patient_dimension))


# --------------------------------------------------
# DISPLAY DIMENSION HISTORY
# --------------------------------------------------

print("\nPATIENT DIMENSION HISTORY")

for record in patient_dimension:
    print(record)


# --------------------------------------------------
# VALIDATION
# --------------------------------------------------

print("\nVALIDATION")

total_records = len(patient_dimension)

current_records = [
    record for record in patient_dimension
    if record["current_flag"] is True
]

historical_records = [
    record for record in patient_dimension
    if record["current_flag"] is False
]

assert total_records == 2
assert len(current_records) == 1
assert len(historical_records) == 1

# Historical city before update
historical_city = next(
    record["city"] for record in patient_dimension
    if record["effective_from"] <= date(2026, 1, 15)
    and (
        record["effective_to"] is None
        or date(2026, 1, 15) < record["effective_to"]
    )
)

# Current city after update
current_city = current_records[0]["city"]

assert historical_city == "Hyderabad"
assert current_city == "Warangal"

print("Total dimension records:", total_records)
print("Historical records:", len(historical_records))
print("Current records:", len(current_records))
print("Historical city:", historical_city)
print("Current city:", current_city)

print("\nVALIDATION PASSED")
print("Duplicate CDC delivery did not create duplicate history.")
print("Current dimension state is correct.")
print("Historical dimension state is preserved.")
