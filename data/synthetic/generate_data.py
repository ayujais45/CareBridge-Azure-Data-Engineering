
import csv
import json
import random
from pathlib import Path
from datetime import date, timedelta

random.seed(42)

BASE = Path(__file__).resolve().parent
BASE.mkdir(parents=True, exist_ok=True)

def write_csv(filename, rows, fields):
    with open(BASE / filename, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)

# 1. Clinics
clinics = [
    {"clinic_id": f"CLINIC{i:03}", "clinic_name": f"CareBridge Clinic {i}",
     "city": city, "region": region}
    for i, (city, region) in enumerate([
        ("Bengaluru", "South"), ("Mysuru", "South"),
        ("Chennai", "South"), ("Hyderabad", "South"),
        ("Pune", "West"), ("Mumbai", "West"),
        ("Delhi", "North"), ("Jaipur", "North"),
        ("Kolkata", "East"), ("Bhubaneswar", "East")
    ], start=1)
]
write_csv("clinics.csv", clinics, list(clinics[0]))

# 2. Patients
patients = [
    {"patient_id": f"P{i:06}", "patient_name": f"Patient {i}",
     "age": random.randint(1, 95),
     "gender": random.choice(["Female", "Male", "Other"]),
     "clinic_id": random.choice(clinics)["clinic_id"]}
    for i in range(1, 5001)
]
write_csv("patients.csv", patients, list(patients[0]))

# 3. Appointments
appointments = []
start = date(2026, 1, 1)

for i in range(1, 15001):
    appointments.append({
        "appointment_id": f"A{i:06}",
        "patient_id": random.choice(patients)["patient_id"],
        "clinic_id": random.choice(clinics)["clinic_id"],
        "appointment_date": (start + timedelta(days=random.randint(0, 364))).isoformat(),
        "status": random.choice(["Scheduled", "Completed", "Cancelled", "No-Show"])
    })

# Controlled duplicate and invalid records
appointments.append(appointments[0].copy())
appointments.append({
    "appointment_id": "A_INVALID",
    "patient_id": "P999999",
    "clinic_id": "CLINIC999",
    "appointment_date": "not-a-date",
    "status": "Unknown"
})
write_csv("appointments.csv", appointments, list(appointments[0]))

# 4. Visits
visits = [
    {"visit_id": f"V{i:06}",
     "appointment_id": f"A{random.randint(1, 15000):06}",
     "patient_id": random.choice(patients)["patient_id"],
     "clinic_id": random.choice(clinics)["clinic_id"],
     "visit_date": (start + timedelta(days=random.randint(0, 364))).isoformat(),
     "diagnosis_code": random.choice(["J06.9", "E11.9", "I10", "M54.5"])}
    for i in range(1, 10001)
]
write_csv("visits.csv", visits, list(visits[0]))

# 5. Billing
billing = [
    {"bill_id": f"B{i:06}",
     "visit_id": f"V{random.randint(1, 10000):06}",
     "patient_id": random.choice(patients)["patient_id"],
     "clinic_id": random.choice(clinics)["clinic_id"],
     "bill_date": (start + timedelta(days=random.randint(0, 364))).isoformat(),
     "gross_amount": round(random.uniform(500, 20000), 2),
     "discount": round(random.uniform(0, 300), 2)}
    for i in range(1, 6001)
]
billing.append(billing[0].copy())
billing.append({
    "bill_id": "B_INVALID", "visit_id": "V999999",
    "patient_id": "P999999", "clinic_id": "CLINIC999",
    "bill_date": "not-a-date", "gross_amount": -500,
    "discount": 0
})
write_csv("billing.csv", billing, list(billing[0]))

# 6. Payments
payments = [
    {"payment_id": f"PAY{i:06}",
     "bill_id": f"B{random.randint(1, 6000):06}",
     "payment_date": (start + timedelta(days=random.randint(0, 364))).isoformat(),
     "payment_amount": round(random.uniform(100, 15000), 2),
     "payment_method": random.choice(["Card", "UPI", "Cash", "Insurance"])}
    for i in range(1, 6001)
]
write_csv("payments.csv", payments, list(payments[0]))

# 7. CDC changes for Mission D
cdc_changes = [
    {"sequence_id": 1, "entity": "billing", "operation": "INSERT",
     "record_id": "B006001",
     "data": {"bill_id": "B006001", "visit_id": "V000001",
              "patient_id": "P000001", "clinic_id": "CLINIC001",
              "bill_date": "2026-12-01",
              "gross_amount": 5000, "discount": 200}},
    {"sequence_id": 2, "entity": "billing", "operation": "UPDATE",
     "record_id": "B006001",
     "data": {"bill_id": "B006001", "visit_id": "V000001",
              "patient_id": "P000001", "clinic_id": "CLINIC001",
              "bill_date": "2026-12-01",
              "gross_amount": 5500, "discount": 200}},
    {"sequence_id": 3, "entity": "billing", "operation": "DELETE",
     "record_id": "B006001", "data": {}}
]

with open(BASE / "cdc_changes.json", "w", encoding="utf-8") as file:
    json.dump(cdc_changes, file, indent=2)

print("===== CAREBRIDGE SYNTHETIC DATA GENERATED =====")
for file in sorted(BASE.iterdir()):
    if file.is_file():
        print(f"{file.name}: {file.stat().st_size:,} bytes")

print("Patients:", len(patients))
print("Appointments:", len(appointments))
print("Visits:", len(visits))
print("Billing:", len(billing))
print("Payments:", len(payments))
print("Clinics:", len(clinics))
print("CDC changes:", len(cdc_changes))
