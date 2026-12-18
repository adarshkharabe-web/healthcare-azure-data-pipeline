# Healthcare Azure Data Pipeline

An end-to-end data engineering project on Microsoft Azure. It moves hospital data from Azure SQL Database through the Medallion Architecture (Bronze, Silver, Gold) using Azure Data Factory, ADLS Gen2, Azure Databricks and Delta Lake, with validation, quarantine of bad records and reporting views.

## Problem Statement

A hospital keeps its daily operational data (appointments, encounters, claims, prescriptions, lab results) in Azure SQL Database. Management needs consistent daily reports, but staff run separate queries and prepare spreadsheets by hand. Data entry errors (negative claim amounts, future birth dates, discharge before admission) lead to misleading numbers.

The goal is an automated pipeline that copies the data, validates it, separates bad records and publishes reliable reporting views with one agreed definition for every measure.

## Architecture

```mermaid
flowchart LR
    A[Azure SQL Database<br/>10 source tables] -->|Azure Data Factory<br/>Lookup, ForEach, Copy| B[ADLS Gen2<br/>Parquet, batch-wise folders]
    B -->|Databricks notebook| C[Bronze<br/>Delta tables]
    C -->|Databricks notebook<br/>validate and standardise| D[Silver<br/>Delta tables]
    C -.->|rejected records| Q[(Quarantine<br/>rejected_records)]
    D --> E[Gold<br/>dimension, fact and KPI views]
    F[(Control schema<br/>source_config, extract_runs)] <-.-> A
```

## Tech Stack

- **Azure SQL Database**: source system and control tables
- **Azure Data Factory**: orchestration (Lookup, ForEach, Copy, Stored Procedure, Execute Pipeline and Databricks Notebook activities)
- **ADLS Gen2**: landing zone for Parquet files
- **Azure Databricks (PySpark, Spark SQL)**: Bronze, Silver and Gold processing
- **Delta Lake**: table storage for the Medallion layers
- **T-SQL**: table definitions, control logic, stored procedures

## Source Data

10 tables: `hospitals`, `departments`, `providers`, `patients`, `insurance_plans`, `appointments`, `encounters`, `claims`, `prescriptions`, `lab_results`.

The sample data is small (30 rows per table) and contains deliberate quality issues (blank names, future birth dates, negative amounts, wrong time order, invalid statuses, padded or lower-case values) so that the Silver layer has real problems to catch.

## How the Pipeline Works

### 1. Extraction: `pl_hc_sql_to_adls`
1. **GetWindow** reads the current UTC time, used as the high-watermark of the run.
2. **GetTables** reads the table list and load mode from `control_schema.source_config`.
3. **CopyTables** (ForEach, sequential) copies each table with a dynamic query.
4. **RecordExtract** (Stored Procedure) logs rows read and copied in `control_schema.extract_runs`.

Files land in ADLS as `landing/healthcare/sql/<run-id>/<table>/` in Parquet format. Data Factory reaches storage through a system-assigned managed identity.

### 2. Incremental Loading
- The first run is a **full load** (`last_success` is empty).
- Later runs extract only rows where `updated_at` is between the last successful load and the run's high-watermark.
- `control_schema.commit_batch` moves `last_success` forward only when every expected table was extracted for the batch.

### 3. Bronze Layer: `pl_hc_adls_to_bronze` and `databricks/bronze_nb.py`
- Reads each table's Parquet files for the batch.
- Writes Delta tables to the `bronze` schema with audit columns: `batch_id`, `load_mode`, `source`, `ingestion_time`.
- Compares row counts with the extract log, skips empty tables and removes earlier rows of the same batch, so re-runs do not create duplicates.

### 4. Silver Layer: `pl_hc_bronze_to_silver` and `databricks/silver_nb.py`
For every table the notebook:
1. keeps the latest version of each record and flags keys that arrived more than once in the same batch,
2. **standardises** values (trims text, upper-cases code columns such as status, gender and currency, valid nulls stay null),
3. **validates** the record,
4. writes valid records to `silver.<table>` and rejected records to `quarantine.rejected_records`.

| Check | Examples |
|---|---|
| Required fields | IDs, names, specialty, city and other mandatory columns are not null or blank |
| Allowed values | appointment, encounter, claim, prescription and lab statuses, encounter type, gender |
| Business rules | no future birth date, no negative claim amounts, quantity ordered above zero |
| Time order | `seen_at` not before `checked_in_at`, `discharged_at` not before `admitted_at`, `first_final_at` not before `collected_at`, a completed appointment must have `seen_at` |
| Relationships | child records must point to an existing parent (patient, provider, department, encounter, plan) |

Each quarantined record keeps its table name, record ID, batch ID, all reasons (a record with several errors is stored once) and the original record as JSON.

On the sample data the Silver notebook rejected 26 records across the 10 tables, and values such as `completed`, ` closed ` and `usd` were standardised instead of rejected.

### 5. Gold Layer: `databricks/gold_views.sql`
Deleted records are excluded. Patient and clinician names and exact birth dates are not exposed (`dim_patient` has an age band instead).

- **5 dimension views**: `dim_hospital`, `dim_department`, `dim_provider`, `dim_patient`, `dim_insurance_plan`
- **5 fact views**: `fact_appointment`, `fact_encounter`, `fact_claim`, `fact_prescription`, `fact_lab_result` (original record level, hospital derived through the department, joins on primary keys so rows are not multiplied)
- **6 KPI views** with written definitions:

| View | Definition |
|---|---|
| `kpi_appointment_summary` | Daily totals by status. No-show rate = NO_SHOW ÷ (COMPLETED + NO_SHOW) × 100, blank when the denominator is zero |
| `kpi_waiting_time` | Minutes from check-in to first clinician contact for completed appointments with valid times |
| `kpi_inpatient_stay` | Completed stays and average stay in days for CLOSED INPATIENT encounters, by discharge month |
| `kpi_claim_summary` | Claim counts by status per hospital, payer, submission month and currency. Denial rate = DENIED ÷ (DENIED + APPROVED + PAID) × 100. Amounts exclude DRAFT and VOID |
| `kpi_lab_turnaround` | Minutes from specimen collection to the first final result for FINAL and CORRECTED observations |
| `kpi_medication_orders` | Orders (ACTIVE and COMPLETED) and distinct patients by medication and order month. These are orders, not medicines dispensed |

### 6. Orchestration: `pl_hc_sql_to_adls_orchestrated.json`
One run executes: GetWindow → GetTables → CopyTables → Bronze pipeline → Silver pipeline → CommitBatch. The watermark moves forward only after every stage succeeds.

## Project Status

| Part | Status |
|---|---|
| Source tables, sample data, control schema | Done, run on Azure |
| Extraction to ADLS Gen2 with incremental logic | Done, run on Azure |
| Bronze layer | Done, run on Azure |
| Silver layer and Gold views | Code written, validated on the sample data with a local Spark test. Azure run to follow |
| Full orchestrated run, Power BI dashboard, failure alerts | Planned |

## Repository Structure

```
healthcare-azure-data-pipeline/
├── README.md
├── sql/
│   ├── 01_create_tables.sql                   # 10 source tables
│   ├── 02_sample_data.sql                     # sample data, 30 rows per table
│   └── 03_control_tables.sql                  # control schema and stored procedures
├── adf/
│   ├── pl_hc_sql_to_adls.json                 # extraction pipeline
│   ├── pl_hc_adls_to_bronze.json              # Bronze pipeline
│   ├── pl_hc_bronze_to_silver.json            # Silver pipeline
│   └── pl_hc_sql_to_adls_orchestrated.json    # full run: extract, Bronze, Silver, commit
└── databricks/
    ├── bronze_nb.py                           # Bronze notebook
    ├── silver_nb.py                           # Silver notebook
    └── gold_views.sql                         # Gold dimension, fact and KPI views
```

## How to Run

1. Create an Azure SQL Database and run the scripts in `sql/` in order (01, 02, 03).
2. Create an ADLS Gen2 storage account with a container named `landing`.
3. In Azure Data Factory create the linked services `ls_hc_sql`, `ls_hc_adls` and `ls_hc_databricks`, and the datasets `ds_hc_sql` and `ds_hc_adls` (Parquet, with a `folder` parameter).
4. Give the Data Factory managed identity the **Storage Blob Data Contributor** role on the storage account.
5. In Databricks import `bronze_nb.py`, `silver_nb.py` and `gold_views.sql` as notebooks (keep the names `bronze_nb` and `silver_nb`). In `bronze_nb.py` provide the storage account name and access through a secret scope, never hard-coded.
6. Import the ADF pipelines from `adf/`, replace the notebook path placeholder with your Databricks user, and run `pl_hc_sql_to_adls` (use the orchestrated version for the full flow).
7. Run `gold_views.sql` once to create the Gold views.

> Never commit storage keys, passwords or tokens to this repository.

## Roadmap

- [x] Source tables, sample data and control schema
- [x] Metadata-driven extraction to ADLS Gen2 with incremental loading logic
- [x] Bronze layer in Databricks
- [x] Silver validation, quarantine and standardisation (code)
- [x] Gold dimension, fact and KPI views (code)
- [ ] Azure run of Silver and Gold, and a single orchestrated run end to end
- [ ] Power BI dashboard and failure alerts

## Author

**Adarsh Kharabe**, Data Engineering fresher
[LinkedIn](https://www.linkedin.com/in/adarsh-kharabe-986163349/) | adarshkharabe@gmail.com

