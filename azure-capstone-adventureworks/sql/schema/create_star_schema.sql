-- ============================================================
-- AdventureWorks Capstone: Star Schema DDL
-- Azure SQL Server
-- Author: Siri Chandana Dhurjati
-- ============================================================

-- ── Watermark Control ─────────────────────────────────────
CREATE TABLE dbo.watermark_control (
    table_name   NVARCHAR(100) NOT NULL PRIMARY KEY,
    last_loaded  DATETIME2     NOT NULL DEFAULT '1900-01-01 00:00:00'
);

INSERT INTO dbo.watermark_control (table_name, last_loaded) VALUES
('dim_customer', '1900-01-01 00:00:00'),
('dim_product',  '1900-01-01 00:00:00'),
('fact_sales',   '1900-01-01 00:00:00');

-- ── Dimension: Customer (SCD Type 2) ─────────────────────
CREATE TABLE dbo.dim_customer (
    customer_sk    INT IDENTITY(1,1) PRIMARY KEY,
    customer_id    INT            NOT NULL,
    first_name     NVARCHAR(100)  NOT NULL,
    last_name      NVARCHAR(100)  NOT NULL,
    email_address  NVARCHAR(255)  NOT NULL,
    phone          NVARCHAR(50)   NULL,
    effective_date DATE           NOT NULL,
    expiry_date    DATE           NOT NULL DEFAULT '9999-12-31',
    is_current     BIT            NOT NULL DEFAULT 1,
    load_date      DATE           NOT NULL
);
CREATE INDEX ix_dim_customer_id       ON dbo.dim_customer (customer_id);
CREATE INDEX ix_dim_customer_current  ON dbo.dim_customer (customer_id, is_current);

-- ── Dimension: Product (SCD Type 2) ──────────────────────
CREATE TABLE dbo.dim_product (
    product_sk     INT IDENTITY(1,1) PRIMARY KEY,
    product_id     INT             NOT NULL,
    product_name   NVARCHAR(255)   NOT NULL,
    product_number NVARCHAR(50)    NULL,
    color          NVARCHAR(50)    NULL,
    size           NVARCHAR(10)    NULL,
    weight         DECIMAL(8,2)    NULL,
    list_price     DECIMAL(10,2)   NOT NULL,
    standard_cost  DECIMAL(10,2)   NOT NULL,
    subcategory    NVARCHAR(100)   NULL,
    category       NVARCHAR(100)   NULL,
    effective_date DATE            NOT NULL,
    expiry_date    DATE            NOT NULL DEFAULT '9999-12-31',
    is_current     BIT             NOT NULL DEFAULT 1,
    load_date      DATE            NOT NULL
);
CREATE INDEX ix_dim_product_id ON dbo.dim_product (product_id);

-- ── Dimension: Date ───────────────────────────────────────
CREATE TABLE dbo.dim_date (
    date_key       INT  PRIMARY KEY,   -- YYYYMMDD integer key
    full_date      DATE NOT NULL,
    year           SMALLINT NOT NULL,
    quarter        TINYINT  NOT NULL,
    month_num      TINYINT  NOT NULL,
    month_name     NVARCHAR(20) NOT NULL,
    week_of_year   TINYINT  NOT NULL,
    day_of_week    TINYINT  NOT NULL,
    day_name       NVARCHAR(20) NOT NULL,
    is_weekend     BIT      NOT NULL,
    fiscal_year    SMALLINT NOT NULL,
    fiscal_quarter TINYINT  NOT NULL
);

-- ── Fact: Sales ───────────────────────────────────────────
CREATE TABLE dbo.fact_sales (
    fact_sk              BIGINT IDENTITY(1,1) PRIMARY KEY,
    sales_order_id       INT            NOT NULL,
    sales_order_detail_id INT           NOT NULL,
    customer_sk          INT            NOT NULL REFERENCES dbo.dim_customer(customer_sk),
    product_sk           INT            NOT NULL REFERENCES dbo.dim_product(product_sk),
    order_date_key       INT            NOT NULL REFERENCES dbo.dim_date(date_key),
    order_date           DATE           NOT NULL,
    ship_date            DATE           NULL,
    order_qty            SMALLINT       NOT NULL,
    unit_price           DECIMAL(10,2)  NOT NULL,
    discount_pct         DECIMAL(5,2)   NOT NULL DEFAULT 0,
    line_total           DECIMAL(12,2)  NOT NULL,
    load_date            DATE           NOT NULL
);
CREATE INDEX ix_fact_sales_order_id   ON dbo.fact_sales (sales_order_id);
CREATE INDEX ix_fact_sales_date       ON dbo.fact_sales (order_date_key);
CREATE INDEX ix_fact_sales_customer   ON dbo.fact_sales (customer_sk);
CREATE INDEX ix_fact_sales_product    ON dbo.fact_sales (product_sk);

-- ── Aggregation: Monthly Revenue ──────────────────────────
CREATE TABLE dbo.agg_monthly_revenue (
    year            SMALLINT       NOT NULL,
    fiscal_year     SMALLINT       NOT NULL,
    month_num       TINYINT        NOT NULL,
    month_name      NVARCHAR(20)   NOT NULL,
    total_revenue   DECIMAL(14,2)  NOT NULL,
    total_orders    INT            NOT NULL,
    total_units_sold INT           NOT NULL,
    avg_order_value DECIMAL(10,2)  NOT NULL,
    PRIMARY KEY (year, month_num)
);
