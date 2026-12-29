
from datetime import datetime, timedelta

alerts = []

# Scenario 1: Failed pipeline
pipeline_status = "FAILED"

if pipeline_status == "FAILED":
    alerts.append({
        "alert_type": "PIPELINE_FAILURE",
        "severity": "HIGH",
        "message": "Orders pipeline execution failed."
    })

# Scenario 2: Stale data
last_data_update = datetime.now() - timedelta(hours=30)
stale_threshold_hours = 24

data_age_hours = (
    datetime.now() - last_data_update
).total_seconds() / 3600

if data_age_hours > stale_threshold_hours:
    alerts.append({
        "alert_type": "STALE_DATA",
        "severity": "MEDIUM",
        "message": f"Data is {data_age_hours:.1f} hours old."
    })

# Scenario 3: Quality gate failure
quality_score = 75
quality_threshold = 90

if quality_score < quality_threshold:
    alerts.append({
        "alert_type": "QUALITY_GATE_FAILURE",
        "severity": "HIGH",
        "message": (
            f"Quality score {quality_score}% is below "
            f"threshold {quality_threshold}%."
        )
    })

# Display alerts
print("=" * 50)
print("AUTOMATED ALERTING SIMULATION")
print("=" * 50)

for alert in alerts:
    print("\nALERT GENERATED")
    print(f"Type     : {alert['alert_type']}")
    print(f"Severity : {alert['severity']}")
    print(f"Message  : {alert['message']}")

print("\n" + "=" * 50)
print(f"Total alerts generated: {len(alerts)}")

assert len(alerts) == 3
assert alerts[0]["alert_type"] == "PIPELINE_FAILURE"
assert alerts[1]["alert_type"] == "STALE_DATA"
assert alerts[2]["alert_type"] == "QUALITY_GATE_FAILURE"

print("VALIDATION PASSED")
print("All three alert scenarios were detected.")
print("This is a local alerting simulation.")
