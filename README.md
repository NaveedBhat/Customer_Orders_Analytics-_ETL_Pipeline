# Customer Orders Analytics ETL Pipeline

> A production-grade, end-to-end Data Engineering pipeline built on **Databricks**, **Delta Lake**, and **Unity Catalog** — following the **Medallion Architecture** (Bronze → Silver → Gold) with automated orchestration, data quality checks, audit logging, and email alerting.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Pipeline DAG](#pipeline-dag)
- [Data Flow](#data-flow)
- [Notebooks](#notebooks)
- [Delta Tables](#delta-tables)
- [Data Quality](#data-quality)
- [Observability](#observability)
- [Configuration](#configuration)
- [Setup & Deployment](#setup--deployment)
- [Pipeline Results](#pipeline-results)

---

## Project Overview

This project implements a fully automated **Customer Orders Analytics ETL Pipeline** that ingests raw CSV data daily, cleans and validates it, joins datasets, produces business-ready aggregations, and sends an email summary — all without any manual intervention.

| Metric | Value |
|---|---|
| Raw datasets | 2 (Customers, Orders) |
| Delta tables produced | 9 |
| Pipeline tasks | 13 |
| Average runtime | ~3 minutes 35 seconds |
| Execution mode | Serverless (Databricks) |
| Orchestration | Databricks Workflows |
| Notification | Email alert on success / failure |

---

## Architecture

```
Raw CSV Files (Unity Catalog Volume)
          │
          ▼
┌─────────────────────────────────────┐
│           BRONZE LAYER              │
│  Raw data ingested as-is            │
│  + _ingested_at + _source_file      │
│  bronze_customers | bronze_orders   │
└─────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────┐
│           SILVER LAYER              │
│  Cleaned, typed, validated          │
│  silver_customers | silver_orders   │
└─────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────┐
│       DATA QUALITY GATE             │
│  4 checks before Gold runs          │
│  Pipeline stops if any check fails  │
└─────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────┐
│            GOLD LAYER               │
│  Business-ready aggregations        │
│  customer_order_mart                │
│  gold_customers | gold_orders       │
│  gold_combined                      │
└─────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────┐
│         OBSERVABILITY               │
│  pipeline_config + audit_log        │
│  Email alert with row counts        │
└─────────────────────────────────────┘
```

---

## Tech Stack

| Technology | Purpose |
|---|---|
| **Databricks** (Free Edition) | Compute, Notebooks, Workflows |
| **Apache Spark / PySpark** | Distributed data processing |
| **Delta Lake** | ACID-compliant table storage |
| **Unity Catalog** | Data governance, table registry, volumes |
| **Databricks Workflows** | Job orchestration, task dependencies |
| **Databricks Secret Scope** | Secure credential storage |
| **GitHub** | Version control |
| **Gmail SMTP** | Email alerting |
| **Python** | Notebook language |

---

## Project Structure

```
Customer_Orders_Analytics-_ETL_Pipeline/
│
├── 00_Config.py                  # Central config — single source of truth
├── 00_Start_Task.py              # Pipeline gate — validates files exist
│
├── 01_Bronze_Customer_ETL.py     # Ingest customers_raw.csv → bronze_customers
├── 01_Bronze_Orders_ETL.py       # Ingest orders_raw.csv → bronze_orders
│
├── 02_Silver_Customer_ETL.py     # Clean customers → silver_customers
├── 02_Silver_Orders_ETL.py       # Clean orders → silver_orders
│
├── 03_Data_Quality_Check.py      # 4-check quality gate before Gold
│
├── 04_Customer_Order_Mart.py     # JOIN silver tables → customer_order_mart
│
├── 05_Gold_Customer_ETL.py       # Customers by country → gold_customers
├── 05_Gold_Orders_ETL.py         # Revenue by category → gold_orders
├── 06_Gold_Combined_ETL.py       # Advanced aggregations → gold_combined
│
├── 07_Pipeline_Config.py         # Metadata registry → pipeline_config table
├── 08_Audit_Log.py               # Row count audit → pipeline_audit_log
└── 09_Email_Alert.py             # SMTP email notification
```

---

## Pipeline DAG

```
Start_Task
     │
     ▼
Pipeline_Config
     │
     ├──────────────────────────┐
     ▼                          ▼
Bronze_Customers          Bronze_Orders
     │                          │
     ▼                          ▼
Silver_Customers          Silver_Orders
     │                          │
     └──────────┬───────────────┘
                ▼
        Data_Quality_Check
                │
     ┌──────────┼──────────────┐
     ▼          ▼              ▼
Gold_Customers  Gold_Orders  Customer_Order_Mart
     │          │              │
     │          │              ▼
     │          │          Gold_Combined
     │          │              │
     └──────────┴──────────────┘
                │
                ▼
           Audit_Log
                │
                ▼
           Email_Alert  ◄── runs regardless of success/failure (ALL_DONE)
```

**Parallel execution:** Bronze Customers + Bronze Orders run simultaneously. Silver Customers + Silver Orders run simultaneously. This reduces total runtime significantly compared to sequential execution.

---

## Data Flow

### Input Data

| File | Rows | Key Columns |
|---|---|---|
| `customers_raw.csv` | 75 | customer_id, name, city, country, email, phone, age, signup_date |
| `orders_raw.csv` | 80 | order_id, customer_id, product_name, category, quantity, total_amount, order_date, status, discount |

### Bronze Layer
- Data ingested **exactly as received** — no transformations
- Two metadata columns added automatically:
  - `_ingested_at` — timestamp of ingestion
  - `_source_file` — source file path (using `_metadata.file_path`, Unity Catalog compatible)
- Schema evolution enabled via `.option("overwriteSchema", "true")`

### Silver Layer

**Customers cleaning:**
- `name`, `city`, `country` → `initcap(trim(...))` — Proper Case
- `email` → `lower(trim(...))` — normalized to lowercase
- `signup_date` → `to_date(...)` — string to Date type
- `dropDuplicates()` and null `customer_id` filter applied

**Orders cleaning:**
- `order_date` → `to_date(...)`
- `total_amount` → `.cast("double")`
- `quantity`, `discount` → `.cast("int")`
- `status` → `lower(trim(...))` — normalized
- `_is_valid` flag added: `False` where `total_amount` is null — rows **kept, not deleted**, for downstream investigation

### Gold Layer

| Table | Description |
|---|---|
| `customer_order_mart` | LEFT JOIN silver_customers + silver_orders on customer_id |
| `gold_customers` | Customer count by country |
| `gold_orders` | Revenue by category, orders by status, top products |
| `gold_combined` | Revenue per customer, by country, top products, monthly trend |

---

## Notebooks

### `00_Config`
Central configuration notebook. All table names, file paths, and thresholds defined here once. Every other notebook loads this via `%run ./00_Config`.

```python
CATALOG = "workspace"
SCHEMA  = "customer_etl_project"

RAW_PATH_CUSTOMERS = f"/Volumes/{CATALOG}/{SCHEMA}/raw/customers_raw.csv"
RAW_PATH_ORDERS    = f"/Volumes/{CATALOG}/{SCHEMA}/raw/orders_raw.csv"

BRONZE_CUSTOMERS = f"{CATALOG}.{SCHEMA}.bronze_customers"
SILVER_CUSTOMERS = f"{CATALOG}.{SCHEMA}.silver_customers"
# ... and so on for all tables

MAX_NULL_RATE_ORDER_AMOUNT = 0.15   # DQ threshold
PIPELINE_CONFIG_TABLE = f"{CATALOG}.{SCHEMA}.pipeline_config"
```

To switch environments (dev → staging → prod), change `CATALOG` / `SCHEMA` here only.

### `00_Start_Task`
Pre-flight validation before any data is processed:
- Verifies both raw CSV files physically exist in the Volume
- Verifies the catalog schema exists, creates it if not
- Raises `FileNotFoundError` if any check fails — pipeline stops immediately

### `03_Data_Quality_Check`
Quality gate between Silver and Gold. Four checks:
1. Silver tables are non-empty
2. No null `customer_id` / `order_id` survived Silver cleaning
3. Null rate on `total_amount` stays under `MAX_NULL_RATE_ORDER_AMOUNT` (15%)
4. Referential integrity — every `customer_id` in `silver_orders` exists in `silver_customers`

If any check fails, downstream Gold tasks are skipped.

### `07_Pipeline_Config`
Creates the `pipeline_config` Delta table — the metadata registry of every table in the pipeline. Each entity gets a unique `config_id`. The audit log reads from this table dynamically — no table names are hardcoded in the audit notebook.

```
config_id | entity_name | layer    | table_name
1         | customers   | bronze   | ...bronze_customers
2         | customers   | silver   | ...silver_customers
3         | customers   | gold     | ...gold_customers
4         | orders      | bronze   | ...bronze_orders
5         | orders      | silver   | ...silver_orders
6         | orders      | gold     | ...gold_orders
7         | combined    | mart     | ...customer_order_mart
8         | combined    | gold     | ...gold_combined
```

### `08_Audit_Log`
Runs after every pipeline execution. Reads `pipeline_config`, loops through every active `config_id`, counts rows in each table, and appends results to `pipeline_audit_log`. Append-only — historical runs are never deleted.

### `09_Email_Alert`
Sends an automated email after every run. Uses Databricks Secret Scope for credentials — never hardcoded. Two email branches:
- **Success:** row counts from the latest audit log batch
- **Failure:** data quality issues listed clearly

---

## Delta Tables

| Table | Layer | Rows | Description |
|---|---|---|---|
| `bronze_customers` | Bronze | 75 | Raw customers, as received |
| `bronze_orders` | Bronze | 80 | Raw orders, as received |
| `silver_customers` | Silver | 75 | Cleaned, standardized customers |
| `silver_orders` | Silver | 80 | Cleaned orders with `_is_valid` flag |
| `customer_order_mart` | Mart | 80 | Customers + Orders joined |
| `gold_customers` | Gold | 5 | Customer count by country |
| `gold_orders` | Gold | 5 | Revenue by category |
| `gold_combined` | Gold | 63 | Revenue per customer |
| `pipeline_config` | Meta | 8 | Pipeline entity registry |
| `pipeline_audit_log` | Meta | grows | Append-only run history |

---

## Data Quality

Four checks run automatically before any Gold table is built:

```
Check 1: Silver tables are non-empty
         silver_customers > 0 rows
         silver_orders > 0 rows

Check 2: No null keys survived Silver cleaning
         null customer_id in silver_customers = 0
         null order_id in silver_orders = 0
         null customer_id in silver_orders = 0

Check 3: Null rate threshold
         total_amount null rate < 15%
         (configurable via MAX_NULL_RATE_ORDER_AMOUNT in 00_Config)

Check 4: Referential integrity
         Every customer_id in silver_orders
         must exist in silver_customers
```

If any check fails, the pipeline raises a `ValueError` and all downstream tasks are skipped. The email alert still fires with the failure details.

---

## Observability

### Pipeline Config Table
Every table in the pipeline is registered with a `config_id`. Adding a new dataset in the future requires only adding rows to this table — the audit log picks it up automatically on the next run.

### Audit Log
Every pipeline run appends one row per table to `pipeline_audit_log`:

```
log_id | run_id              | config_id | entity    | layer  | row_count | status
1      | 20260706_163500_abc | 1         | customers | bronze | 75        | Success
2      | 20260706_163500_abc | 2         | customers | silver | 75        | Success
...
```

Query any historical run:
```sql
SELECT * FROM pipeline_audit_log
WHERE run_id = '20260706_163500_abc'
ORDER BY config_id
```

### Email Alert
Automatic email sent after every run:
```
Subject: ETL Pipeline Run Summary — Success

Customer_Orders_ETL_Pipeline completed successfully.
Run timestamp: 2026-07-06 16:38:00

Row counts:
  bronze_customers    : 75 rows
  bronze_orders       : 80 rows
  silver_customers    : 75 rows
  silver_orders       : 80 rows
  customer_order_mart : 80 rows
  gold_customers      : 5 rows
  gold_orders         : 5 rows
  gold_combined       : 63 rows
```

---

## Configuration

### Environment Variables (in `00_Config`)

| Variable | Default | Description |
|---|---|---|
| `CATALOG` | `workspace` | Unity Catalog name |
| `SCHEMA` | `customer_etl_project` | Database schema |
| `MAX_NULL_RATE_ORDER_AMOUNT` | `0.15` | Max allowed null rate on total_amount |
| `PIPELINE_CONFIG_TABLE` | `...pipeline_config` | Metadata registry table |
| `PIPELINE_AUDIT_LOG_TABLE` | `...pipeline_audit_log` | Audit log table |

### Secret Scope (for Email)
```bash
# Create once via Databricks CLI
databricks secrets create-scope alert-creds
databricks secrets put-secret alert-creds smtp_user
databricks secrets put-secret alert-creds smtp_pass
databricks secrets put-secret alert-creds alert_to
```

---

## Setup & Deployment

### Prerequisites
- Databricks workspace (Free Edition or higher)
- Unity Catalog enabled
- GitHub account

### Step 1 — Upload Raw Data
Upload both CSV files to the Unity Catalog Volume:
```
/Volumes/workspace/customer_etl_project/raw/customers_raw.csv
/Volumes/workspace/customer_etl_project/raw/orders_raw.csv
```

### Step 2 — Import Notebooks
Clone this repository as a Git folder in Databricks Workspace:
```
Git repository URL: https://github.com/NaveedBhat/Customer_Orders_Analytics-_ETL_Pipeline.git
Git provider: GitHub
```

### Step 3 — Configure Secrets
Set up the Databricks Secret Scope for email credentials (see Configuration section above).

### Step 4 — Run Pipeline Config Once
Open and run `07_Pipeline_Config` manually once to create the `pipeline_config` and `pipeline_audit_log` tables.

### Step 5 — Create Workflow Job
Use the provided `databricks.yml` to create the job, or configure manually in Databricks Workflows with the task dependencies shown in the DAG above.

### Step 6 — Run
Click **Run now** in the Databricks job UI. The pipeline runs end to end in approximately 3 minutes 35 seconds and sends an email on completion.

---

## Pipeline Results

| Run | Date | Duration | Status |
|---|---|---|---|
| Initial run | Jul 01, 2026 | 4m 11s | ✅ Succeeded |
| Production run | Jul 06, 2026 | 3m 35s | ✅ Succeeded |

**Email confirmation received after every successful run.**

---

## Author

**Naveed Bhat**
- GitHub: [@NaveedBhat](https://github.com/NaveedBhat)
- Email: naveedbhat085@gmail.com

---

*Built with Databricks Free Edition · Delta Lake · Unity Catalog · PySpark*
