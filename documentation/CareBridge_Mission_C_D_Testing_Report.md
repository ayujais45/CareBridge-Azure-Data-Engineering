# CareBridge – Mission C & Mission D Testing Report

**Project:** CareBridge Azure Data Engineering  
**Scope covered:** Mission C (PySpark and Delta Lake) and Mission D (CDC and SCD Type 2)  
**Execution environment:** Local Windows environment using Python, PySpark, Apache Spark and Delta Lake  
**Deployment status:** Local implementation and simulation; no live Azure services were deployed.

## 1. Objective

This report records the implementation checks and execution results for the tasks completed by Ayushi: large-scale data processing with PySpark/Delta Lake (Mission C), and CDC/SCD Type 2 processing for billing data (Mission D).

## 2. Mission C – Test Results

| Test ID | Test area | Test performed | Expected / observed result | Status |
|---|---|---|---|---|
| C-01 | Spark setup | Created a local Spark session and ran a sample DataFrame | Spark session worked; sample count = 3 | PASS |
| C-02 | Delta setup | Wrote and read a Delta table | 3 rows read; Delta transaction log created | PASS |
| C-03 | Bronze ingestion | Ingested six CSV datasets and CDC JSON into Bronze Delta | 42,017 source records ingested | PASS |
| C-04 | Silver transformation | Standardized data, deduplicated, validated references and quarantined invalid records | 42,010 accepted; 2 quarantined | PASS |
| C-05 | Gold analytics | Built appointment, clinic revenue and payment summaries | 9,369 daily appointment rows; 10 clinic rows; 4 payment-method rows | PASS |
| C-06 | Incremental MERGE | Applied a two-record incremental batch and reran it | Final target 15,001 rows; replay did not add a duplicate | PASS |
| C-07 | Schema evolution | Attempted append with an additional column, then enabled schema merge | Append without evolution rejected; mergeSchema accepted new column | PASS |
| C-08 | Performance investigation | Compared basic and partitioned billing aggregation | Observed 4.678 s vs 0.450 s in one local run (about 90.4% lower elapsed time) | PASS |

### Silver data quality summary

| Dataset | Accepted Silver rows | Quarantined rows |
|---|---:|---:|
| Clinics | 10 | 0 |
| Patients | 5,000 | 0 |
| Appointments | 15,000 | 1 |
| Visits | 10,000 | 0 |
| Billing | 6,000 | 1 |
| Payments | 6,000 | 0 |
| **Total** | **42,010** | **2** |

The two quarantined records were the deliberately invalid appointment and billing records in the synthetic input. Duplicate appointment and billing rows were removed during deduplication.

## 3. Mission D – Test Results

| Test ID | Test area | Test performed | Expected / observed result | Status |
|---|---|---|---|---|
| D-01 | Baseline load | Loaded Silver billing as the initial SCD2 state | 6,000 baseline billing records | PASS |
| D-02 | INSERT | Processed CDC sequence 1 for B006001 | Version created with gross amount 5,000 | PASS |
| D-03 | UPDATE | Processed CDC sequence 2 for B006001 | Prior version closed; new version gross amount 5,500 | PASS |
| D-04 | DELETE | Processed CDC sequence 3 for B006001 | Current deletion tombstone created | PASS |
| D-05 | History | Queried all B006001 versions | Three versions retained for sequences 1, 2 and 3 | PASS |
| D-06 | Current-key uniqueness | Checked for more than one current row per billing key | No duplicate current keys | PASS |
| D-07 | Replay safety | Reran the same CDC input | All three events skipped; history remained at 6,003 rows | PASS |
| D-08 | Active billing filter | Filtered to current, non-deleted billing records | 6,000 active records; tombstone excluded | PASS |

### SCD Type 2 version check

| Sequence | Operation | Gross amount | Current flag | Deleted flag |
|---:|---|---:|---|---|
| 1 | INSERT | 5,000 | false | false |
| 2 | UPDATE | 5,500 | false | false |
| 3 | DELETE tombstone | 5,500 | true | true |

Final SCD2 table: **6,003 rows** — 6,001 current rows and 2 historical rows. The current rows include one current tombstone for the deleted billing record.

Active billing analytics uses `current_flag = true` and `is_deleted = false`, resulting in 6,000 active billing records. The observed active billing amount was 60,895,645.07.

## 4. Output Locations

- Bronze Delta tables: `data/landing/bronze/`
- Silver Delta tables: `data/validated/silver/`
- Gold analytics: `data/curated/gold/`
- Incremental MERGE output: `data/landing/incremental/appointments`
- Performance output: `data/curated/performance/billing_by_clinic`
- SCD2 billing history: `data/curated/scd2/billing_history`
- Mission C implementation: `mission_C_PySpark_Delta/`
- Mission D implementation: `mission_D_CDC_SCD2/`

## 5. Evidence

The `screenshots/` directory contains execution evidence for Bronze ingestion, Delta setup, Silver transformation, Gold analytics, incremental MERGE, schema evolution, performance analysis and CDC/SCD2 processing. A separate replay-safety screenshot should be added after capturing the second successful Mission D run.

## 6. Notes and Limitations

- All records used for this implementation are synthetic.
- The performance timings are from one local run and are not a guaranteed production benchmark.
- The CDC input does not contain source event timestamps; SCD2 effective timestamps are generated at processing time.
- The local project demonstrates the processing logic and Delta Lake behavior. It does not establish that ADLS Gen2, Azure Data Factory, Azure Databricks, Azure SQL or Microsoft Entra were deployed or configured.
- The CDC script performs the close-old-version and append-new-version operations as separate Delta transactions; this local implementation does not claim multi-step atomicity across those operations.

## 7. Conclusion

The tested Mission C and Mission D workflows completed successfully in the local environment. The tests verified Bronze/Silver/Gold processing, data quarantine, incremental replay behavior, schema evolution, a local performance comparison, CDC INSERT/UPDATE/DELETE handling, SCD Type 2 history, tombstone handling, current-key uniqueness and CDC replay protection.
