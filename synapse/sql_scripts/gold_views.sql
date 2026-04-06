-- ============================================================
-- Gold Layer: Synapse SQL Serverless Views
-- ============================================================
-- These views sit over Silver Delta tables stored in ADLS Gen2.
-- They provide business-ready aggregations consumable by
-- Power BI, Azure SQL, and downstream applications.
--
-- Datasource: ADLS Gen2 Silver zone (Delta format)
-- Engine: Azure Synapse SQL Serverless
-- ============================================================

-- ============================================================
-- 1. External Data Source (ADLS Gen2 Silver Zone)
-- ============================================================
IF NOT EXISTS (SELECT * FROM sys.external_data_sources WHERE name = 'silver_adls')
BEGIN
    CREATE EXTERNAL DATA SOURCE silver_adls
    WITH (
        LOCATION = 'abfss://silver@<storage_account>.dfs.core.windows.net',
        CREDENTIAL = [silver_managed_identity]
    );
END
GO

-- ============================================================
-- 2. Gold Schema
-- ============================================================
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'gold')
    EXEC('CREATE SCHEMA gold');
GO

-- ============================================================
-- 3. vw_orders_current — Current Orders (SCD2 current version)
-- ============================================================
CREATE OR ALTER VIEW gold.vw_orders_current
AS
SELECT
    order_id,
    customer_id,
    order_date,
    product_code,
    CAST(quantity AS BIGINT)        AS quantity,
    CAST(unit_price AS FLOAT)       AS unit_price,
    CAST(total_value AS FLOAT)      AS total_value,
    region_code,
    status,
    is_valid,
    _silver_loaded_at,
    _valid_from
FROM
    OPENROWSET(
        BULK 'delta/orders/',
        DATA_SOURCE = 'silver_adls',
        FORMAT = 'DELTA'
    )
    WITH (
        order_id        BIGINT,
        customer_id     BIGINT,
        order_date      DATE,
        product_code    VARCHAR(50),
        quantity        BIGINT,
        unit_price      FLOAT,
        total_value     FLOAT,
        region_code     VARCHAR(10),
        status          VARCHAR(30),
        is_valid        BIT,
        _silver_loaded_at DATETIME2,
        _valid_from     DATETIME2,
        _is_current     BIT
    ) AS orders_data
WHERE
    _is_current = 1
    AND is_valid = 1;
GO

-- ============================================================
-- 4. vw_orders_daily_summary — Daily KPI Aggregation
-- ============================================================
CREATE OR ALTER VIEW gold.vw_orders_daily_summary
AS
SELECT
    order_date                          AS summary_date,
    region_code,
    status,
    COUNT(DISTINCT order_id)            AS total_orders,
    COUNT(DISTINCT customer_id)         AS unique_customers,
    SUM(CAST(quantity AS BIGINT))       AS total_units_sold,
    ROUND(SUM(CAST(total_value AS FLOAT)), 2)   AS total_revenue,
    ROUND(AVG(CAST(total_value AS FLOAT)), 2)   AS avg_order_value,
    MIN(CAST(total_value AS FLOAT))     AS min_order_value,
    MAX(CAST(total_value AS FLOAT))     AS max_order_value,
    GETUTCDATE()                        AS _gold_refreshed_at
FROM
    gold.vw_orders_current
GROUP BY
    order_date,
    region_code,
    status;
GO

-- ============================================================
-- 5. vw_orders_by_product — Product-level Revenue Summary
-- ============================================================
CREATE OR ALTER VIEW gold.vw_orders_by_product
AS
SELECT
    product_code,
    region_code,
    COUNT(DISTINCT order_id)            AS order_count,
    SUM(CAST(quantity AS BIGINT))       AS units_sold,
    ROUND(SUM(CAST(total_value AS FLOAT)), 2)   AS total_revenue,
    ROUND(AVG(CAST(unit_price AS FLOAT)), 2)    AS avg_unit_price,
    MIN(order_date)                     AS first_order_date,
    MAX(order_date)                     AS last_order_date
FROM
    gold.vw_orders_current
GROUP BY
    product_code,
    region_code;
GO

-- ============================================================
-- 6. vw_customer_summary — Customer Lifetime Value
-- ============================================================
CREATE OR ALTER VIEW gold.vw_customer_summary
AS
SELECT
    o.customer_id,
    COUNT(DISTINCT o.order_id)              AS total_orders,
    SUM(CAST(o.total_value AS FLOAT))       AS lifetime_value,
    ROUND(AVG(CAST(o.total_value AS FLOAT)), 2) AS avg_order_value,
    MIN(o.order_date)                       AS first_order_date,
    MAX(o.order_date)                       AS last_order_date,
    DATEDIFF(DAY, MIN(o.order_date), MAX(o.order_date)) AS customer_tenure_days,
    STRING_AGG(DISTINCT o.region_code, ', ') AS regions_active
FROM
    gold.vw_orders_current o
GROUP BY
    o.customer_id;
GO

-- ============================================================
-- 7. vw_pipeline_health — Data Freshness Monitoring
-- ============================================================
CREATE OR ALTER VIEW gold.vw_pipeline_health
AS
SELECT
    'orders'                            AS table_name,
    MAX(order_date)                     AS latest_data_date,
    MAX(_silver_loaded_at)              AS latest_silver_load,
    COUNT(*)                            AS total_current_rows,
    DATEDIFF(
        MINUTE,
        MAX(_silver_loaded_at),
        GETUTCDATE()
    )                                   AS minutes_since_refresh,
    CASE
        WHEN DATEDIFF(MINUTE, MAX(_silver_loaded_at), GETUTCDATE()) <= 90
        THEN 'FRESH'
        WHEN DATEDIFF(MINUTE, MAX(_silver_loaded_at), GETUTCDATE()) <= 240
        THEN 'STALE'
        ELSE 'CRITICAL'
    END                                 AS freshness_status
FROM
    gold.vw_orders_current;
GO

-- ============================================================
-- 8. Stored Procedure: usp_RefreshGoldStats
--    Materialises Gold aggregates into Azure SQL target table
-- ============================================================
CREATE OR ALTER PROCEDURE gold.usp_RefreshGoldStats
    @summary_date DATE = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @summary_date IS NULL
        SET @summary_date = CAST(DATEADD(DAY, -1, GETUTCDATE()) AS DATE);

    -- This SP would be called from ADF pipeline PL_Gold_Load_AzureSQL
    -- to push daily summary into Azure SQL for Power BI DirectQuery
    SELECT
        summary_date,
        region_code,
        status,
        total_orders,
        unique_customers,
        total_units_sold,
        total_revenue,
        avg_order_value,
        _gold_refreshed_at
    FROM gold.vw_orders_daily_summary
    WHERE summary_date = @summary_date;
END;
GO
