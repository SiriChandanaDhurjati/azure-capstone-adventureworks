# Azure Data Engineering Capstone — AdventureWorks

> End-to-end cloud data pipeline using a **medallion architecture** (Bronze → Silver → Gold) built on Microsoft Azure.  
> MSc Computer Science Capstone Project · Teesside University · 2024

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          Azure Data Factory (Orchestration)                 │
│  ┌──────────┐   ┌──────────────────────────────────────────────────────┐   │
│  │  Source  │   │  ADLS Gen2                                           │   │
│  │ AdventureWorks│→│  /bronze  (raw CSV/JSON)                          │   │
│  │  (SQL/CSV)│   │  /silver  (cleansed Parquet)                       │   │
│  └──────────┘   │  /gold    (aggregated Parquet)                      │   │
│                 └────────────────────┬─────────────────────────────────┘   │
│                                      │                                      │
│                          Azure Databricks (PySpark)                         │
│                          Raw → Cleanse → Model → Aggregate                  │
│                                      │                                      │
│                          Azure SQL Server (Gold Layer)                      │
│                          Star Schema: Fact + Dimension tables               │
│                                      │                                      │
│                          Power BI (Dashboards & KPIs)                       │
└─────────────────────────────────────────────────────────────────────────────┘
```

**CI/CD:** Azure DevOps YAML pipelines deploy ADF ARM templates and Databricks notebooks across Dev → QA → Prod.

---

## Repository Structure

```
azure-capstone-adventureworks/
├── adf/
│   ├── pipelines/
│   │   ├── pl_ingest_bronze.json          # Raw ingestion pipeline
│   │   ├── pl_transform_silver.json       # Silver transformation trigger
│   │   └── pl_load_gold.json              # Gold aggregation pipeline
│   ├── datasets/
│   │   ├── ds_adls_bronze_csv.json
│   │   ├── ds_adls_silver_parquet.json
│   │   └── ds_sql_gold.json
│   └── linked_services/
│       ├── ls_adls_gen2.json
│       └── ls_azure_sql.json
├── databricks/
│   ├── notebooks/
│   │   ├── 01_bronze_to_silver.py         # Cleanse & SCD Type 2
│   │   ├── 02_silver_to_gold.py           # Aggregations & star schema
│   │   └── 00_utils.py                    # Shared helpers
│   └── config/
│       └── pipeline_config.json
├── sql/
│   ├── schema/
│   │   ├── create_fact_sales.sql
│   │   ├── create_dim_customer.sql
│   │   ├── create_dim_product.sql
│   │   └── create_dim_date.sql
│   └── stored_procedures/
│       ├── usp_load_fact_sales.sql
│       └── usp_watermark_update.sql
├── devops/
│   ├── azure-pipelines.yml                # CI/CD pipeline
│   └── deploy_adf.sh
├── powerbi/
│   └── adventureworks_report.pbix         # Power BI report file
├── tests/
│   ├── test_silver_transformations.py
│   └── test_data_quality.py
└── README.md
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Orchestration | Azure Data Factory (ADF) |
| Storage | ADLS Gen2 (Bronze / Silver / Gold zones) |
| Processing | Azure Databricks, PySpark |
| Serving | Azure SQL Server |
| Visualisation | Power BI (DAX, data modelling) |
| CI/CD | Azure DevOps (YAML pipelines, ARM deployments) |
| Version Control | Git / Azure Repos |

---

## Pipeline Details

### 1. Bronze Layer — Raw Ingestion (`pl_ingest_bronze`)

- **Source:** AdventureWorks CSV/JSON files (Sales, Products, Customers, Dates)
- **Pattern:** Parameterised ADF pipeline with `ForEach` activity iterating over a lookup table of source files
- **Trigger:** Event-based trigger fires on new file arrival in ADLS Gen2 landing zone
- **Output:** Raw files written to `/bronze/` with no transformation; original data is preserved

### 2. Silver Layer — Cleansing & SCD Type 2 (`01_bronze_to_silver.py`)

PySpark transformations applied:
- Null imputation and type casting for all columns
- Deduplication using `dropDuplicates()` on business keys
- **SCD Type 2** logic for Customer and Product dimensions — tracks historical changes with `effective_date`, `expiry_date`, `is_current` flags
- Watermark-based incremental extraction using a `last_loaded` timestamp stored in SQL Server
- Schema-drift detection: pipeline fails fast if unexpected columns arrive
- Output written as **Parquet** to `/silver/` partitioned by `load_date`

### 3. Gold Layer — Star Schema & Aggregations (`02_silver_to_gold.py`)

- **Fact table:** `fact_sales` — grain at order-line level; foreign keys to all dimension tables
- **Dimension tables:** `dim_customer`, `dim_product`, `dim_date`
- Aggregations: monthly revenue, units sold, top products by region
- Output loaded to **Azure SQL Server** via JDBC for Power BI consumption

---

## Key Design Decisions

| Decision | Rationale |
|----------|----------|
| Medallion architecture | Clear separation of raw, cleansed, and business-ready data; enables reprocessing without data loss |
| Parquet format in Silver/Gold | Columnar compression reduces storage cost ~60% vs CSV; faster Power BI DirectQuery |
| SCD Type 2 | Preserves dimension history for accurate point-in-time reporting |
| Watermark incremental loads | Avoids full-table scans; scales to large datasets without increasing ADF cost |
| Parameterised ADF pipelines | Single pipeline handles multiple tables — no code duplication |

---

## Data Quality Checks

Automated checks run post every Silver and Gold load:

```python
# tests/test_data_quality.py
def test_row_count_reconciliation(bronze_df, silver_df):
    """Silver must contain same or fewer rows than Bronze (dedup allowed)."""
    assert silver_df.count() <= bronze_df.count()

def test_no_nulls_in_key_columns(silver_df):
    key_cols = ["customer_id", "product_id", "order_date"]
    for col in key_cols:
        null_count = silver_df.filter(silver_df[col].isNull()).count()
        assert null_count == 0, f"Null values found in {col}"

def test_scd_type2_integrity(dim_df):
    """Each business key must have exactly one current record."""
    current = dim_df.filter(dim_df.is_current == True)
    dupes = current.groupBy("business_key").count().filter("count > 1")
    assert dupes.count() == 0
```

---

## CI/CD Pipeline (Azure DevOps)

```yaml
# devops/azure-pipelines.yml
trigger:
  branches:
    include: [main, develop]

stages:
  - stage: Validate
    jobs:
      - job: LintAndTest
        steps:
          - script: python -m pytest tests/ -v
            displayName: 'Run data quality unit tests'

  - stage: DeployDev
    condition: succeeded()
    jobs:
      - job: DeployADF
        steps:
          - task: AzureResourceManagerTemplateDeployment@3
            inputs:
              deploymentScope: 'Resource Group'
              action: 'Create Or Update Resource Group'
              templateLocation: 'Linked artifact'
              csmFile: 'adf/arm_template.json'

  - stage: DeployProd
    condition: and(succeeded(), eq(variables['Build.SourceBranch'], 'refs/heads/main'))
    jobs:
      - deployment: ProdDeploy
        environment: 'production'
```

---

## How to Run Locally (Dev Setup)

```bash
# 1. Clone repo
git clone https://github.com/sirdhurjati/azure-capstone-adventureworks.git
cd azure-capstone-adventureworks

# 2. Configure credentials (never commit secrets)
cp config/pipeline_config.json.example config/pipeline_config.json
# Edit pipeline_config.json with your ADLS and SQL connection strings

# 3. Run unit tests
pip install pyspark pytest
python -m pytest tests/ -v

# 4. Deploy to Azure
bash devops/deploy_adf.sh --env dev
```

---

## Results

- Pipeline processes ~1M AdventureWorks rows per run end-to-end in under 8 minutes
- Power BI dashboard surfaces sales, inventory, and customer KPIs with sub-3-second refresh
- Zero data-loss across 20+ test pipeline runs validated by reconciliation checks
- CI/CD pipeline promoted to production with zero manual steps

---

## Author

**Siri Chandana Dhurjati**  
MSc Computer Science, Teesside University  
[siridhurjati@outlook.com](mailto:siridhurjati@outlook.com) · [github.com/sirdhurjati](https://github.com/sirdhurjati)
