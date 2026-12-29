# CareBridge – Azure Data Engineering Lakehouse

## Project Overview

**CareBridge** is a healthcare data engineering project designed to build a scalable, reliable, and secure healthcare analytics platform using Azure data engineering concepts and technologies.

The project simulates a healthcare network that generates data from multiple sources, including patients, appointments, visits, billing, payments, and clinics.

The objective is to develop an end-to-end data pipeline that ingests, processes, validates, transforms, and analyzes healthcare data while supporting incremental processing, Change Data Capture (CDC), Slowly Changing Dimension Type 2 (SCD2), data quality, security, governance, and recovery.

The solution follows the **Medallion Lakehouse Architecture**, consisting of Bronze, Silver, and Gold data layers.

---

## Project Objectives

- Build a centralized healthcare data lakehouse.
- Implement scalable data ingestion from multiple source systems.
- Automate metadata-driven ingestion workflows.
- Process large datasets using Apache Spark and PySpark.
- Implement Delta Lake for reliable data storage and processing.
- Apply data cleansing, validation, and quality checks.
- Implement incremental data processing and CDC.
- Maintain historical records using SCD Type 2.
- Develop analytical datasets for healthcare reporting.
- Implement security, access control, and governance practices.
- Perform failure-injection testing and recovery validation.
- Improve pipeline reliability, performance, and maintainability.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud data engineering platform |
| Azure Data Lake Storage Gen2 | Centralized data storage |
| Azure Data Factory | Data ingestion and orchestration |
| Azure Databricks | Distributed data processing |
| Apache Spark | Large-scale data processing |
| PySpark | Data transformations and analytics |
| Delta Lake | ACID transactions, MERGE, and schema evolution |
| Python | Pipeline development and automation |
| SQL | Data querying and analytical reporting |
| JSON | CDC events and configuration data |
| Git and GitHub | Version control and collaboration |

---

## Architecture

The project follows a Medallion Architecture.

### Bronze Layer – Raw Data

The Bronze layer stores incoming source data with minimal transformation.

Responsibilities:
- Ingest data from multiple healthcare sources.
- Preserve source records.
- Maintain ingestion metadata.
- Support repeatable data processing.

### Silver Layer – Validated Data

The Silver layer contains cleaned, standardized, and validated datasets.

Responsibilities:
- Remove duplicate records.
- Handle missing and invalid values.
- Apply schema validation.
- Separate rejected records.
- Maintain consistent data formats.
- Apply incremental updates and CDC processing.

### Gold Layer – Business Analytics

The Gold layer contains aggregated and analytics-ready datasets.

Responsibilities:
- Generate healthcare analytics.
- Calculate appointment summaries.
- Analyze clinic revenue.
- Summarize payment methods.
- Support reporting and business intelligence.

### Overall Data Flow

```text
Healthcare Source Systems
          |
          v
  Azure Data Factory
          |
          v
 Azure Data Lake Storage
          |
          v
     Bronze Layer
          |
          v
   PySpark Processing
          |
          v
     Silver Layer
          |
          v
  Data Quality and CDC
          |
          v
      Gold Layer
          |
          v
    SQL Analytics
          |
          v
 Reporting and Insights
```

---

## Project Missions

The project is divided into seven major missions.

### Mission A – Azure Data Lake Storage Gen2

Focuses on establishing the centralized healthcare data lake.

Key activities:
- Configure the data lake storage structure.
- Organize healthcare datasets.
- Establish containers and directories.
- Support structured data storage.
- Prepare storage for downstream processing.

### Mission B – Azure Data Factory Metadata-Driven Ingestion

Focuses on building reusable and configurable ingestion workflows.

Key activities:
- Configure metadata-driven ingestion.
- Support multiple source datasets.
- Automate ingestion workflows.
- Reduce repetitive pipeline configuration.
- Monitor ingestion execution.

### Mission C – PySpark and Delta Lake Processing

Focuses on distributed data processing and lakehouse transformations.

Key activities:
- Initialize and test Spark.
- Ingest raw datasets into Bronze.
- Transform and validate data into Silver.
- Generate Gold analytics tables.
- Implement incremental processing.
- Perform Delta Lake MERGE operations.
- Demonstrate schema evolution.
- Investigate processing performance.

### Mission D – CDC and SCD Type 2

Focuses on maintaining historical changes in healthcare billing data.

Key activities:
- Process CDC INSERT, UPDATE, and DELETE events.
- Track source sequence numbers.
- Maintain historical versions of records.
- Implement SCD Type 2 processing.
- Maintain current and historical records.
- Handle deleted records using tombstones.
- Prevent duplicate processing during event replay.

### Mission E – Data Quality and Reconciliation

Focuses on validating healthcare data and ensuring consistency.

Key activities:
- Perform data quality checks.
- Identify missing and invalid records.
- Detect duplicate records.
- Validate source-to-target consistency.
- Generate reconciliation results.
- Separate rejected records for investigation.

### Mission F – SQL Analytics

Focuses on providing analytical access to processed healthcare data.

Key activities:
- Develop SQL-based analytical queries.
- Generate healthcare reporting datasets.
- Analyze appointments and clinic performance.
- Analyze billing and payment information.
- Support business reporting requirements.

### Mission G – Security and Governance

Focuses on protecting healthcare data and maintaining controlled access.

Key activities:
- Apply identity and access management concepts.
- Implement role-based access control.
- Define data access permissions.
- Apply governance practices.
- Support secure handling of healthcare information.

---

## Failure-Injection and Recovery Drill

The project includes failure-injection and recovery testing to evaluate pipeline reliability.

Key activities:
- Introduce controlled pipeline failures.
- Identify failed processing operations.
- Validate error handling.
- Test recovery and rerun procedures.
- Verify data consistency after recovery.
- Confirm that repeated execution does not create unintended duplicate records.

## Advanced Extensions

Advanced extensions aim to improve the platform beyond the core requirements.

These may include:
- Pipeline monitoring and observability.
- Processing performance improvements.
- Automated validation.
- Recovery automation.
- Improved data governance.
- Additional analytics and operational reporting.

---

## Dataset Information

The project uses synthetic healthcare datasets.

| Dataset | Description |
|---|---|
| patients.csv | Patient information |
| appointments.csv | Appointment records |
| visits.csv | Patient visit information |
| billing.csv | Healthcare billing records |
| payments.csv | Payment transactions |
| clinics.csv | Clinic information |
| cdc_changes.json | Change Data Capture events |

**Privacy note:** The project uses synthetic data for development, testing, and demonstration. It is not intended to process real patient medical records.

---

## Repository Structure

```text
CareBridge-Azure-Data-Engineering/
│
├── data/
│   ├── synthetic/
│   ├── raw/
│   ├── validated/
│   └── curated/
│
├── mission_A_ADLS_Gen2/
│
├── mission_B_ADF_Ingestion/
│
├── mission_C_PySpark_Delta/
│
├── mission_D_CDC_SCD2/
│
├── mission_E_Data_Quality/
│
├── mission_F_SQL_Analytics/
│
├── mission_G_Security_Governance/
│
├── failure_injection_recovery/
│
├── advanced_extensions/
│
├── documentation/
│
├── screenshots/
│
├── requirements.txt
│
└── README.md
```

*Note: Folder names may vary depending on the implementation contributed by each team member.*

---

## Installation and Setup

### Prerequisites

- Python 3.10 or compatible version.
- Java Development Kit compatible with the selected Spark version.
- Apache Spark / PySpark.
- Delta Lake.
- Git.
- Azure account and required Azure services for cloud deployment.

### Clone the Repository

```bash
git clone https://github.com/ayujais45/CareBridge-Azure-Data-Engineering.git
```

Navigate into the project:

```bash
cd CareBridge-Azure-Data-Engineering
```

### Install Python Dependencies

```bash
python -m pip install -r requirements.txt
```

### Verify PySpark

```bash
python -c "import pyspark; print(pyspark.__version__)"
```

### Verify Delta Lake

```bash
python -c "import delta; print('Delta Lake is available')"
```

Additional environment configuration may be required depending on the operating system and Spark installation.

---

## Testing and Validation

The project includes testing across multiple stages:

- Source data ingestion validation.
- Record count verification.
- Schema validation.
- Duplicate detection.
- Invalid record identification.
- Bronze-to-Silver transformation validation.
- Gold analytics verification.
- Delta Lake transaction testing.
- Incremental MERGE validation.
- Schema evolution testing.
- CDC sequence validation.
- SCD Type 2 historical record verification.
- Replay safety and idempotency testing.
- Data quality and reconciliation checks.
- Security and governance validation.
- Failure recovery testing.

Testing evidence and implementation documentation are maintained in the relevant project folders.

---

## Deployment and Execution Status

The project is designed around Azure data engineering services and their integration.

**Implementation distinction:** Local Spark and Delta Lake execution can be used to develop and validate processing logic when cloud resources are unavailable. Local execution does not, by itself, establish that Azure Data Factory, ADLS Gen2, or Azure Databricks have been deployed or executed in Azure.

The deployment status of each mission should be verified against its actual implementation and execution evidence.

---

## Team Collaboration

The project is developed collaboratively, with different team members responsible for individual missions and technical acceptance activities.

Git and GitHub are used for:
- Source code management.
- Collaboration.
- Version tracking.
- Integration of mission implementations.
- Maintaining project documentation and testing evidence.

---

## Expected Outcomes

At completion, CareBridge aims to provide:

1. A structured healthcare data lakehouse architecture.
2. Reusable data ingestion workflows.
3. Scalable data processing using PySpark.
4. Reliable Delta Lake storage and transformations.
5. Incremental processing and CDC support.
6. Historical data tracking through SCD Type 2.
7. Data quality and reconciliation capabilities.
8. Analytics-ready healthcare datasets.
9. Security and governance controls.
10. Tested failure recovery and pipeline reliability.

---

## Conclusion

CareBridge demonstrates the design and implementation of an end-to-end healthcare data engineering platform using Azure data engineering concepts, Apache Spark, PySpark, Delta Lake, and SQL.

By combining ingestion, transformation, data quality, CDC, historical tracking, analytics, security, and recovery practices, the project establishes a foundation for reliable and scalable healthcare data management.

