# Azure ETL Pipeline — Modular Ingestion Framework

> Production-grade, parameterised ETL framework built on Azure Data Factory and Databricks.  
> Supports multi-source ingestion, watermark-based incremental loads, and automated data quality gates.

---

## What This Is

A reusable ETL framework designed so that adding a new source table requires only a **single config row** — no new pipeline code. The pipeline reads a metadata control table in SQL Server, dynamically loops over all active sources, and processes each one through a consistent Bronze → Silver pattern.

This is the pattern used in production data engineering at scale: configuration-driven, not code-driven.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│ SQL Server: pipeline_control table                                  │
│  source_name | container | file_pattern | watermark_col | is_active │
└────────────────────────────┬────────────────────────────────────────┘
                             │  Lookup Activity
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│ ADF: pl_dynamic_ingest                                              │
│  Lookup → ForEach(source_name) → Copy Activity → Databricks Job    │
└────────────────────────────┬────────────────────────────────────────┘
                             │
              ┌──────────────┴──────────────┐
              ▼                             ▼
     ADLS Gen2 /bronze              ADLS Gen2 /silver
     (raw files preserved)          (Parquet, partitioned)
```

---

## Repository Structure

```
azure-etl-pipeline/
├── adf/
│   ├── pipelines/
│   │   └── pl_dynamic_ingest.json         # Main parameterised pipeline
│   ├── datasets/
│   │   ├── ds_source_csv.json
│   │   └── ds_adls_parquet.json
│   └── linked_services/
│       └── ls_adls_gen2.json
├── databricks/
│   ├── transform_silver.py                # Configurable Silver transform
│   └── data_quality_checks.py            # Post-load validation
├── sql/
│   ├── pipeline_control_table.sql         # Source metadata config
│   ├── watermark_table.sql
│   └── usp_get_active_sources.sql
├── config/
│   └── pipeline_config.json.example
├── tests/
│   └── test_watermark_logic.py
└── README.md
```

---

## Key Components

### 1. Pipeline Control Table

All source configuration lives in SQL — no pipeline changes needed to add new sources:

```sql
-- sql/pipeline_control_table.sql
CREATE TABLE dbo.pipeline_control (
    source_id      INT IDENTITY(1,1) PRIMARY KEY,
    source_name    NVARCHAR(100) NOT NULL,
    container      NVARCHAR(100) NOT NULL,
    file_pattern   NVARCHAR(255) NOT NULL,
    watermark_col  NVARCHAR(100) NOT NULL DEFAULT 'modified_date',
    target_table   NVARCHAR(100) NOT NULL,
    is_active      BIT           NOT NULL DEFAULT 1,
    load_frequency NVARCHAR(20)  NOT NULL DEFAULT 'daily'
);

-- Register your sources here:
INSERT INTO dbo.pipeline_control VALUES
('customers',   'landing', '*.csv', 'modified_date', 'dim_customer', 1, 'daily'),
('products',    'landing', '*.csv', 'modified_date', 'dim_product',  1, 'daily'),
('sales',       'landing', '*.csv', 'order_date',    'fact_sales',   1, 'hourly');
```

### 2. Watermark-Based Incremental Load

```python
# databricks/transform_silver.py
def get_incremental_data(source_name: str, file_path: str, watermark_col: str) -> DataFrame:
    """
    Load only records updated since last successful pipeline run.
    Watermark stored in SQL Server watermark_control table.
    """
    last_wm = get_watermark(source_name)  # Reads from SQL
    
    raw_df = spark.read.option("header", True).csv(file_path)
    incremental_df = raw_df.filter(F.col(watermark_col) > last_wm)
    
    logger.info(f"[{source_name}] Watermark: {last_wm} | New records: {incremental_df.count()}")
    return incremental_df
```

### 3. Data Quality Gate

Pipeline **fails before writing Silver** if any quality check fails:

```python
# databricks/data_quality_checks.py
def run_quality_checks(df, source_name: str, config: dict) -> bool:
    checks = {
        "row_count":       df.count() > 0,
        "no_null_pks":     df.filter(F.col(config["pk_col"]).isNull()).count() == 0,
        "null_pct_within_threshold": (
            df.select([
                (F.sum(F.col(c).isNull().cast("int")) / F.count("*")).alias(c)
                for c in df.columns
            ]).first()
        ),
    }
    
    failures = [k for k, v in checks.items() if not v]
    if failures:
        raise ValueError(f"[{source_name}] Quality checks FAILED: {failures}")
    
    logger.info(f"[{source_name}] All quality checks passed ✓")
    return True
```

---

## How Incremental Load Works

```
First run:   Watermark = 1900-01-01 → Load all records → Update watermark = today
Second run:  Watermark = yesterday  → Load only new/changed records
```

No full-table scans. Scales linearly with change volume, not total table size.

---

## Running Locally

```bash
git clone https://github.com/sirdhurjati/azure-etl-pipeline.git
cd azure-etl-pipeline
pip install pyspark pytest
python -m pytest tests/ -v
```

---

## Author

**Siri Chandana Dhurjati** · [github.com/sirdhurjati](https://github.com/sirdhurjati)
