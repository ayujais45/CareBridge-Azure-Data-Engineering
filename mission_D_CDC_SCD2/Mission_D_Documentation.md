# Mission D – CDC and SCD Type 2

## 1. Objective
Implement Change Data Capture (CDC) and Slowly Changing Dimension Type 2 (SCD2) for CareBridge billing data using PySpark and Delta Lake.

## 2. Technologies
- Python
- PySpark
- Apache Spark
- Delta Lake
- JSON

## 3. Input Data
- Silver billing records: 6,000
- CDC events: 3
- CDC input: data/synthetic/cdc_changes.json
- Silver input: data/validated/silver/billing

## 4. CDC Operations

| Operation | Sequence | Description |
|---|---:|---|
| INSERT | 1 | Creates B006001 with gross amount 5000 |
| UPDATE | 2 | Updates gross amount to 5500 |
| DELETE | 3 | Creates a deletion tombstone |

## 5. SCD Type 2 Fields
- effective_from: Version start timestamp.
- effective_to: Version end timestamp.
- current_flag: Indicates the current version.
- is_deleted: Identifies deleted records.
- last_sequence: Tracks the latest processed CDC sequence.

Previous versions are retained rather than overwritten.

## 6. Validation Results

| Validation | Result |
|---|---:|
| Silver billing records | 6,000 |
| Total SCD2 history records | 6,003 |
| Current records | 6,001 |
| Historical records | 2 |
| Current deleted records | 1 |
| Duplicate current keys | 0 |
| Current uniqueness | PASS |

## 7. Replay Safety
The same CDC input was processed a second time. All three events were skipped because their sequence numbers had already been processed.

The history remained at 6,003 records, confirming replay safety.

## 8. Active Billing Analytics
- Current active billing records: 6,000
- Current active billing amount: 60,895,645.07

Deleted tombstones are excluded from active billing analytics.

## 9. Output
data/curated/scd2/billing_history

The output is stored as a Delta Lake table.

## 10. Azure Architecture Mapping

| Azure Service | Local Implementation |
|---|---|
| Azure Databricks | Local PySpark |
| Delta Lake | Local Delta tables |
| ADLS Gen2 | Local project directories |
| CDC processing | Python and PySpark |

## 11. Deployment Note
This implementation was tested locally using PySpark and Delta Lake. It was not deployed to live Azure services.

## 12. Conclusion
Mission D demonstrates CDC INSERT, UPDATE and DELETE processing, SCD Type 2 history, deletion tombstones, sequence validation, replay safety and current-record uniqueness.
