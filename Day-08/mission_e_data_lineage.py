
# Extension E: Data Lineage Simulation

from datetime import datetime

# Metadata
source_file = "orders_batch_20261229.csv"
batch_id = "BATCH-20261229-001"
pipeline_run_id = "RUN-001"

print("========== SOURCE METADATA ==========")
print("Source file:", source_file)
print("Batch ID:", batch_id)
print("Pipeline Run ID:", pipeline_run_id)


# BRONZE LAYER
bronze_data = [
    {"order_id": 101, "customer": "Pallavi", "amount": "500"},
    {"order_id": 102, "customer": "Riya", "amount": "700"},
    {"order_id": 103, "customer": "Priya", "amount": "900"}
]

print("\n========== BRONZE LAYER ==========")
print("Bronze records:", len(bronze_data))


# SILVER LAYER
silver_data = []

for row in bronze_data:
    silver_data.append({
        "order_id": row["order_id"],
        "customer": row["customer"],
        "amount": float(row["amount"]),
        "batch_id": batch_id,
        "source_file": source_file
    })

print("\n========== SILVER LAYER ==========")
print("Silver records:", len(silver_data))


# GOLD LAYER: KPI
total_sales = sum(row["amount"] for row in silver_data)

gold_kpi = {
    "kpi_name": "Total Sales",
    "kpi_value": total_sales,
    "batch_id": batch_id,
    "pipeline_run_id": pipeline_run_id
}

print("\n========== GOLD KPI ==========")
print(gold_kpi)


# LINEAGE TRACE
lineage = {
    "gold_kpi": gold_kpi["kpi_name"],
    "gold_value": gold_kpi["kpi_value"],
    "silver_table": "silver_orders",
    "bronze_table": "bronze_orders",
    "source_file": source_file,
    "batch_id": batch_id,
    "pipeline_run_id": pipeline_run_id,
    "bronze_record_count": len(bronze_data),
    "silver_record_count": len(silver_data)
}

print("\n========== DATA LINEAGE ==========")

for key, value in lineage.items():
    print(f"{key}: {value}")


# VALIDATION
print("\n========== VALIDATION ==========")

assert len(bronze_data) == 3
assert len(silver_data) == 3
assert total_sales == 2100

assert gold_kpi["batch_id"] == batch_id
assert lineage["source_file"] == source_file
assert lineage["pipeline_run_id"] == pipeline_run_id

print("Gold KPI:", total_sales)
print("Source file:", source_file)
print("Batch ID:", batch_id)

print("\nVALIDATION PASSED")
print("Gold KPI traced to Silver and Bronze.")
print("Source file and batch ID identified.")
print("Record counts verified.")
