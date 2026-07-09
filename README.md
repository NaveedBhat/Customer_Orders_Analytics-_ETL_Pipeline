<div align="center">

<img src="https://img.icons8.com/fluency/120/data-configuration.png" alt="ETL Pipeline Logo" />

# Customer Orders Analytics ETL Pipeline

### Production-Grade Data Engineering Pipeline on Databricks

*A fully automated, end-to-end ETL pipeline that ingests raw customer and order data, cleans and validates it, joins datasets, produces business-ready aggregations, and sends automated email reports — entirely hands-free.*

<br/>

![Status](https://img.shields.io/badge/Status-Active-brightgreen?style=flat-square)
![Platform](https://img.shields.io/badge/Platform-Databricks-FF3621?style=flat-square&logo=databricks)
![Language](https://img.shields.io/badge/Language-PySpark-E25A1C?style=flat-square&logo=apache-spark)
![Storage](https://img.shields.io/badge/Storage-Delta%20Lake-0052CC?style=flat-square)
![Catalog](https://img.shields.io/badge/Catalog-Unity%20Catalog-5C2D91?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-yellow?style=flat-square)
![Author](https://img.shields.io/badge/Author-Naveed%20Bhat-blue?style=flat-square)
![Last Updated](https://img.shields.io/badge/Last%20Updated-July%202026-orange?style=flat-square)

<br/>

![topic](https://img.shields.io/badge/topic-Data%20Engineering-informational?style=flat-square)
![topic](https://img.shields.io/badge/topic-Medallion%20Architecture-informational?style=flat-square)
![topic](https://img.shields.io/badge/topic-ETL%20Pipeline-informational?style=flat-square)
![topic](https://img.shields.io/badge/topic-Delta%20Lake-informational?style=flat-square)
![topic](https://img.shields.io/badge/topic-Databricks%20Workflows-informational?style=flat-square)

</div>

---

## Overview

This project is a **production-grade Customer Orders Analytics ETL Pipeline** built on **Databricks** using **Medallion Architecture** (Bronze → Silver → Gold). It demonstrates real-world Data Engineering practices including parallel task execution, data quality gating, metadata-driven audit logging, and automated email alerts.

The pipeline processes two datasets daily — customers and orders — producing clean, joined, and aggregated Delta tables ready for business intelligence and analytics consumption.

---

## Pipeline At A Glance

| Metric | Value |
|---|---|
| 📁 Raw Datasets | 2 (Customers · Orders) |
| 🗄️ Delta Tables Produced | 9 |
| ⚙️ Pipeline Tasks | 13 |
| ⏱️ Average Runtime | ~3 minutes 35 seconds |
| 🖥️ Execution Mode | Serverless (Databricks) |
| 🔗 Orchestration | Databricks Workflows |
| 📧 Notification | Email on Success / Failure |
| 🏗️ Architecture | Medallion (Bronze → Silver → Gold) |

---

## Tech Stack

<div align="center">

| Layer | Technology |
|---|---|
| **Compute** | Databricks (Serverless) |
| **Processing** | Apache Spark / PySpark |
| **Storage** | Delta Lake (ACID transactions) |
| **Governance** | Unity Catalog |
| **Orchestration** | Databricks Workflows |
| **Version Control** | GitHub |
| **Secrets** | Databricks Secret Scope |
| **Alerting** | Gmail SMTP |
| **Language** | Python 3 |

</div>

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    RAW DATA (Volume)                        │
│         customers_raw.csv    orders_raw.csv                 │
└───────────────────┬─────────────────┬───────────────────────┘
                    │                 │
          ┌─────────▼─────────────────▼─────────┐
          │          BRONZE LAYER                │
          │  Raw ingestion — no transformations  │
          │  + _ingested_at + _source_file       │
          │  bronze_customers | bronze_orders    │
          └─────────────────┬───────────────────┘
                            │
          ┌─────────────────▼───────────────────┐
          │          SILVER LAYER                │
          │  Cleaned · Typed · Validated         │
          │  silver_customers | silver_orders    │
          └─────────────────┬───────────────────┘
                            │
          ┌─────────────────▼───────────────────┐
          │       DATA QUALITY GATE              │
          │  ✓ Non-empty tables                  │
          │  ✓ No null primary keys              │
          │  ✓ Null rate threshold < 15%         │
          │  ✓ Referential integrity             │
          └─────────────────┬───────────────────┘
                            │
     ┌──────────────────────┼──────────────────────┐
     │                      │                      │
┌────▼─────┐          ┌─────▼──────┐         ┌────▼──────┐
│  Gold    │          │  Gold      │         │ Customer  │
│ Customers│          │  Orders    │         │ Order Mart│
└──────────┘          └────────────┘         └─────┬─────┘
                                                   │
                                             ┌─────▼─────┐
                                             │   Gold    │
                                             │ Combined  │
                                             └───────────┘
                            │
          ┌─────────────────▼───────────────────┐
          │          OBSERVABILITY               │
          │  pipeline_config (metadata registry) │
          │  pipeline_audit_log (append-only)    │
          │  Email Alert (success / failure)     │
          └─────────────────────────────────────┘
```

---

## Pipeline DAG

```
                    ┌─────────────┐
                    │  Start_Task │  validates files exist
                    └──────┬──────┘
                           │
                    ┌──────▼──────┐
                    │  Pipeline_  │  creates metadata registry
                    │  Config     │
                    └──────┬──────┘
                           │
           ┌───────────────┴───────────────┐
           │                               │
    ┌──────▼──────┐                 ┌──────▼──────┐
    │  Bronze_    │                 │  Bronze_    │
    │  Customers  │                 │  Orders     │  ← PARALLEL
    └──────┬──────┘                 └──────┬──────┘
           │                               │
    ┌──────▼──────┐                 ┌──────▼──────┐
    │  Silver_    │                 │  Silver_    │
    │  Customers  │                 │  Orders     │  ← PARALLEL
    └──────┬──────┘                 └──────┬──────┘
           │                               │
           └───────────────┬───────────────┘
                    ┌──────▼──────┐
                    │   Data_     │
                    │   Quality_  │  4-check gate
                    │   Check     │
                    └──────┬──────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
┌───────▼──────┐   ┌───────▼──────┐   ┌───────▼──────┐
│    Gold_     │   │    Gold_     │   │  Customer_   │
│   Customers  │   │    Orders    │   │  Order_Mart  │  ← PARALLEL
└───────┬──────┘   └───────┬──────┘   └───────┬──────┘
        │                  │                  │
        │                  │           ┌──────▼──────┐
        │                  │           │    Gold_    │
        │                  │           │   Combined  │
        │                  │           └──────┬──────┘
        └──────────────────┴──────────────────┘
                           │
                    ┌──────▼──────┐
                    │  Audit_Log  │  row counts per table
                    └──────┬──────┘
                           │
                    ┌──────▼──────┐
                    │   Email_    │  fires regardless (ALL_DONE)
                    │   Alert     │
                    └─────────────┘
```

---

## Project Structure

```
Customer_Orders_Analytics-_ETL_Pipeline/
│
├── 📄 00_Config.py                 # Central config — single source of truth
├── 📄 00_Start_Task.py             # Pre-flight validation gate
│
├── 📄 01_Bronze_Customer_ETL.py    # Ingest customers_raw.csv → bronze_customers
├── 📄 01_Bronze_Orders_ETL.py      # Ingest orders_raw.csv → bronze_orders
│
├── 📄 02_Silver_Customer_ETL.py    # Clean + standardize → silver_customers
├── 📄 02_Silver_Orders_ETL.py      # Clean + type cast + flag → silver_orders
│
├── 📄 03_Data_Quality_Check.py     # 4-check quality gate before Gold
│
├── 📄 04_Customer_Order_Mart.py    # JOIN silver tables → customer_order_mart
│
├── 📄 05_Gold_Customer_ETL.py      # Count by country → gold_customers
├── 📄 05_Gold_Orders_ETL.py        # Revenue by category → gold_orders
├── 📄 06_Gold_Combined_ETL.py      # 4 advanced aggregations → gold_combined
│
├── 📄 07_Pipeline_Config.py        # Metadata registry → pipeline_config table
├── 📄 08_Audit_Log.py              # Row count audit → pipeline_audit_log
└── 📄 09_Email_Alert.py            # SMTP email notification
```

---

## Delta Tables

| Table | Layer | Rows | Description |
|---|---|---|---|
| `bronze_customers` | 🟤 Bronze | 75 | Raw customers, ingested as-is |
| `bronze_orders` | 🟤 Bronze | 80 | Raw orders, ingested as-is |
| `silver_customers` | ⚪ Silver | 75 | Cleaned, cased, typed customers |
| `silver_orders` | ⚪ Silver | 80 | Cleaned orders + `_is_valid` flag |
| `customer_order_mart` | 🔵 Mart | 80 | customers LEFT JOIN orders |
| `gold_customers` | 🟡 Gold | 5 | Customer count by country |
| `gold_orders` | 🟡 Gold | 5 | Revenue by category |
| `gold_combined` | 🟡 Gold | 63 | Revenue per customer |
| `pipeline_config` | 🟣 Meta | 8 | Entity registry with config_id |
| `pipeline_audit_log` | 🟣 Meta | grows | Append-only run history |

---

## Data Quality Checks

```python
# Check 1 — Tables are non-empty
silver_customers.count() > 0
silver_orders.count()    > 0

# Check 2 — No null primary keys survived Silver
null customer_id in silver_customers = 0
null order_id    in silver_orders    = 0

# Check 3 — Null rate threshold (configurable in 00_Config)
total_amount null rate < MAX_NULL_RATE_ORDER_AMOUNT  # default 15%

# Check 4 — Referential integrity
every customer_id in silver_orders EXISTS in silver_customers
```

> If **any check fails**, pipeline raises `ValueError`, all Gold tasks are skipped, and Email Alert fires with failure details.

---

## Observability

### Metadata-Driven Audit Log

Every table registered with a unique `config_id` in `pipeline_config`. Audit log reads this registry dynamically — zero hardcoded table names.

```
config_id | entity    | layer  | table_name
1         | customers | bronze | bronze_customers
2         | customers | silver | silver_customers
3         | customers | gold   | gold_customers
4         | orders    | bronze | bronze_orders
5         | orders    | silver | silver_orders
6         | orders    | gold   | gold_orders
7         | combined  | mart   | customer_order_mart
8         | combined  | gold   | gold_combined
```

```sql
-- Query any historical run
SELECT * FROM pipeline_audit_log
WHERE run_date = '2026-07-06'
ORDER BY config_id
```

### Email Alert Sample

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

All configuration lives in `00_Config.py`. To switch environments change two lines only:

```python
CATALOG = "workspace"              # change for new environment
SCHEMA  = "customer_etl_project"   # change for new environment

RAW_PATH_CUSTOMERS        = f"/Volumes/{CATALOG}/{SCHEMA}/raw/customers_raw.csv"
BRONZE_CUSTOMERS          = f"{CATALOG}.{SCHEMA}.bronze_customers"
SILVER_CUSTOMERS          = f"{CATALOG}.{SCHEMA}.silver_customers"
MAX_NULL_RATE_ORDER_AMOUNT = 0.15
PIPELINE_CONFIG_TABLE      = f"{CATALOG}.{SCHEMA}.pipeline_config"
```

---

## Setup & Deployment

**Step 1 — Upload Raw Data**
```
/Volumes/workspace/customer_etl_project/raw/customers_raw.csv
/Volumes/workspace/customer_etl_project/raw/orders_raw.csv
```

**Step 2 — Clone Repository into Databricks**
```
Workspace → Create → Git folder
URL: https://github.com/NaveedBhat/Customer_Orders_Analytics-_ETL_Pipeline.git
```

**Step 3 — Configure Email Secrets**
```bash
databricks secrets create-scope alert-creds
databricks secrets put-secret alert-creds smtp_user
databricks secrets put-secret alert-creds smtp_pass
databricks secrets put-secret alert-creds alert_to
```

**Step 4 — Initialize Metadata Tables**
Run `07_Pipeline_Config` once manually.

**Step 5 — Deploy & Run**
Use `databricks.yml` to deploy the job, then click **Run now**.

---

## Pipeline Run History

| Run | Date | Duration | Status |
|---|---|---|---|
| Initial | Jul 01, 2026 | 4m 11s | ✅ Succeeded |
| Production | Jul 06, 2026 | 3m 35s | ✅ Succeeded |

---

## Key Design Principles

> 🎯 **Single Source of Truth** — `00_Config` defines every table name and path once. All notebooks use variables, never hardcoded strings.

> 🔍 **Metadata-Driven** — `pipeline_config` registry with `config_id` per entity. Adding a new dataset requires only adding rows here — everything else picks it up automatically.

> 🛑 **Fail Fast** — `Start_Task` validates before anything runs. `Data_Quality_Check` gates before Gold. Bad data never reaches reporting tables.

> 🔒 **Non-Destructive** — `_is_valid` flags bad rows instead of deleting them. Audit log is append-only. Raw Bronze data preserved forever.

> ⚡ **Parallel Where Possible** — Bronze runs simultaneously. Silver runs simultaneously. Sequential only where there is a real dependency.

---

## Author

<div align="center">

**Naveed Bhat**

[![GitHub](https://img.shields.io/badge/GitHub-NaveedBhat-181717?style=flat-square&logo=github)](https://github.com/NaveedBhat)
[![Email](https://img.shields.io/badge/Email-naveedbhat085%40gmail.com-D14836?style=flat-square&logo=gmail)](mailto:naveedbhat085@gmail.com)

</div>

---

<div align="center">

*Built with ❤️ using Databricks · Delta Lake · Unity Catalog · PySpark · GitHub · GitLab*
*DEVELOPED BY ❤️  Naveed Mohammad Bhat*

</div>