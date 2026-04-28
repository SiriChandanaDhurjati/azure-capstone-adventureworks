# SQL Practice — Data Engineering Patterns

> T-SQL · Azure SQL · Window Functions · ETL Logic · Data Warehousing  
> Real-world SQL patterns used in production data engineering: ETL, reporting, slowly changing dimensions, and data quality.

---

## What This Is

A curated collection of SQL scripts covering patterns that come up constantly in data engineering roles — not textbook examples, but the kind of queries you write on day one of a real project. All scripts are tested against Azure SQL Server.

---

## Repository Structure

```
sql-practice/
├── etl_patterns/
│   ├── watermark_incremental_load.sql
│   ├── scd_type2_merge.sql
│   ├── upsert_patterns.sql
│   └── row_count_reconciliation.sql
├── window_functions/
│   ├── running_totals.sql
│   ├── ranking_and_percentiles.sql
│   ├── lag_lead_patterns.sql
│   └── moving_averages.sql
├── data_quality/
│   ├── null_percentage_audit.sql
│   ├── referential_integrity_check.sql
│   └── duplicate_detection.sql
├── reporting/
│   ├── revenue_by_month.sql
│   ├── cohort_analysis.sql
│   └── pivot_examples.sql
└── README.md
```

---

## ETL Patterns

### Watermark-Based Incremental Load

```sql
-- etl_patterns/watermark_incremental_load.sql
-- Pattern: load only rows updated since last successful run

DECLARE @last_watermark DATETIME2 = (
    SELECT last_loaded
    FROM   dbo.watermark_control
    WHERE  table_name = 'fact_sales'
);

INSERT INTO dbo.fact_sales_staging (
    sales_order_id, customer_id, product_id,
    order_date, unit_price, order_qty, line_total
)
SELECT
    src.SalesOrderID,
    src.CustomerID,
    src.ProductID,
    src.OrderDate,
    src.UnitPrice,
    src.OrderQty,
    src.UnitPrice * src.OrderQty AS line_total
FROM   SalesLT.SalesOrderDetail  AS src
INNER JOIN SalesLT.SalesOrderHeader AS hdr ON src.SalesOrderID = hdr.SalesOrderID
WHERE  hdr.ModifiedDate > @last_watermark;

-- Update watermark on success
UPDATE dbo.watermark_control
SET    last_loaded = GETDATE()
WHERE  table_name  = 'fact_sales';
```

### SCD Type 2 — MERGE Pattern

```sql
-- etl_patterns/scd_type2_merge.sql
-- Handles inserts, updates (expire old + insert new), no deletes

MERGE dbo.dim_customer AS tgt
USING (
    SELECT customer_id, first_name, last_name, email_address, phone
    FROM   dbo.dim_customer_staging
) AS src
ON  tgt.customer_id = src.customer_id
AND tgt.is_current   = 1

-- No change → do nothing
WHEN MATCHED AND (
    tgt.first_name    = src.first_name    AND
    tgt.last_name     = src.last_name     AND
    tgt.email_address = src.email_address
) THEN UPDATE SET tgt.last_seen = GETDATE()

-- Changed → expire current record
WHEN MATCHED AND (
    tgt.first_name    <> src.first_name OR
    tgt.last_name     <> src.last_name  OR
    tgt.email_address <> src.email_address
) THEN UPDATE SET
    tgt.expiry_date = CAST(GETDATE() AS DATE),
    tgt.is_current  = 0

-- New customer → insert
WHEN NOT MATCHED BY TARGET THEN
    INSERT (customer_id, first_name, last_name, email_address, phone,
            effective_date, expiry_date, is_current)
    VALUES (src.customer_id, src.first_name, src.last_name,
            src.email_address, src.phone,
            CAST(GETDATE() AS DATE), '9999-12-31', 1);

-- Insert new versions of changed records
INSERT INTO dbo.dim_customer
    (customer_id, first_name, last_name, email_address, phone,
     effective_date, expiry_date, is_current)
SELECT
    s.customer_id, s.first_name, s.last_name,
    s.email_address, s.phone,
    CAST(GETDATE() AS DATE), '9999-12-31', 1
FROM dbo.dim_customer_staging s
INNER JOIN dbo.dim_customer c
    ON  c.customer_id = s.customer_id
    AND c.is_current  = 0
    AND c.expiry_date = CAST(GETDATE() AS DATE);
```

---

## Window Functions

### Running Totals & Moving Averages

```sql
-- window_functions/running_totals.sql
SELECT
    order_date,
    daily_revenue,
    SUM(daily_revenue)   OVER (ORDER BY order_date
                               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                                              AS running_total,
    AVG(daily_revenue)   OVER (ORDER BY order_date
                               ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
                                              AS rolling_7day_avg,
    LAG(daily_revenue, 1)OVER (ORDER BY order_date) AS prev_day_revenue,
    daily_revenue - LAG(daily_revenue, 1) OVER (ORDER BY order_date) AS day_on_day_change
FROM (
    SELECT
        CAST(order_date AS DATE) AS order_date,
        SUM(line_total)          AS daily_revenue
    FROM dbo.fact_sales
    GROUP BY CAST(order_date AS DATE)
) daily;
```

### Revenue Percentile Ranking

```sql
SELECT
    customer_id,
    total_spend,
    RANK()       OVER (ORDER BY total_spend DESC)             AS spend_rank,
    NTILE(10)    OVER (ORDER BY total_spend DESC)             AS decile,
    PERCENT_RANK()OVER (ORDER BY total_spend)                 AS percentile_rank,
    CASE
        WHEN NTILE(10) OVER (ORDER BY total_spend DESC) = 1 THEN 'Top 10%'
        WHEN NTILE(10) OVER (ORDER BY total_spend DESC) <= 3 THEN 'Top 30%'
        ELSE 'Standard'
    END AS customer_tier
FROM (
    SELECT customer_id, SUM(line_total) AS total_spend
    FROM   dbo.fact_sales
    GROUP BY customer_id
) spend;
```

---

## Data Quality Checks

```sql
-- data_quality/null_percentage_audit.sql
-- Reports null percentage per column — copy output into pipeline monitoring dashboard

SELECT
    column_name,
    COUNT(*)                                   AS total_rows,
    SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS null_count,
    CAST(
        100.0 * SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) / COUNT(*)
        AS DECIMAL(5,2)
    )                                          AS null_pct
FROM (
    SELECT 'customer_id'   AS column_name, CAST(customer_id   AS NVARCHAR) AS value FROM dbo.fact_sales
    UNION ALL
    SELECT 'product_id',                   CAST(product_id    AS NVARCHAR)           FROM dbo.fact_sales
    UNION ALL
    SELECT 'order_date',                   CAST(order_date    AS NVARCHAR)           FROM dbo.fact_sales
    UNION ALL
    SELECT 'line_total',                   CAST(line_total    AS NVARCHAR)           FROM dbo.fact_sales
) unpivoted
GROUP BY column_name
ORDER BY null_pct DESC;
```

---

## Author

**Siri Chandana Dhurjati** · [github.com/sirdhurjati](https://github.com/sirdhurjati)
