CREATE OR REPLACE TABLE stg_sales AS
SELECT * FROM read_parquet($curated_path);

CREATE OR REPLACE TABLE dim_date AS
SELECT DISTINCT
    CAST(order_date AS DATE) AS date_key,
    YEAR(order_date) AS year,
    QUARTER(order_date) AS quarter,
    MONTH(order_date) AS month,
    MONTHNAME(order_date) AS month_name,
    DAYOFWEEK(order_date) AS day_of_week
FROM stg_sales;

CREATE OR REPLACE TABLE dim_customer AS
SELECT DISTINCT customer_id
FROM stg_sales;

CREATE OR REPLACE TABLE dim_product AS
SELECT ROW_NUMBER() OVER (ORDER BY product) AS product_key, product
FROM (SELECT DISTINCT product FROM stg_sales);

CREATE OR REPLACE TABLE dim_channel AS
SELECT ROW_NUMBER() OVER (ORDER BY channel) AS channel_key, channel
FROM (SELECT DISTINCT channel FROM stg_sales);

CREATE OR REPLACE TABLE fact_sales AS
SELECT
    CAST(s.order_id AS BIGINT) AS order_id,
    CAST(s.order_date AS DATE) AS date_key,
    s.customer_id,
    p.product_key,
    c.channel_key,
    CAST(s.quantity AS INTEGER) AS quantity,
    CAST(s.unit_price AS DOUBLE) AS unit_price,
    CAST(s.unit_cost AS DOUBLE) AS unit_cost,
    CAST(s.revenue AS DOUBLE) AS revenue,
    CAST(s.cost AS DOUBLE) AS cost,
    CAST(s.margin AS DOUBLE) AS margin
FROM stg_sales s
JOIN dim_product p USING (product)
JOIN dim_channel c USING (channel);

CREATE OR REPLACE TABLE mart_daily_sales AS
SELECT
    date_key AS order_date,
    ROUND(SUM(revenue), 2) AS revenue,
    ROUND(SUM(margin), 2) AS margin,
    COUNT(DISTINCT order_id) AS orders,
    COUNT(DISTINCT customer_id) AS customers
FROM fact_sales
GROUP BY date_key
ORDER BY date_key;

CREATE OR REPLACE TABLE mart_product_performance AS
SELECT
    p.product,
    ROUND(SUM(f.revenue), 2) AS revenue,
    ROUND(SUM(f.margin), 2) AS margin,
    SUM(f.quantity) AS units,
    ROUND(SUM(f.margin) / NULLIF(SUM(f.revenue), 0), 4) AS margin_rate
FROM fact_sales f
JOIN dim_product p USING (product_key)
GROUP BY p.product
ORDER BY revenue DESC;

CREATE OR REPLACE TABLE mart_power_bi_sales AS
SELECT
    f.order_id,
    f.date_key AS order_date,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    f.customer_id,
    p.product,
    c.channel,
    f.quantity,
    f.revenue,
    f.cost,
    f.margin
FROM fact_sales f
JOIN dim_date d USING (date_key)
JOIN dim_product p USING (product_key)
JOIN dim_channel c USING (channel_key);

CREATE OR REPLACE TABLE data_quality_results AS
SELECT 'fact_row_count_positive' AS check_name, COUNT(*) > 0 AS passed FROM fact_sales
UNION ALL
SELECT 'order_id_unique', COUNT(*) = COUNT(DISTINCT order_id) FROM fact_sales
UNION ALL
SELECT 'date_fk_complete', COUNT(*) = COUNT(d.date_key)
FROM fact_sales f LEFT JOIN dim_date d USING (date_key)
UNION ALL
SELECT 'product_fk_complete', COUNT(*) = COUNT(p.product_key)
FROM fact_sales f LEFT JOIN dim_product p USING (product_key)
UNION ALL
SELECT 'channel_fk_complete', COUNT(*) = COUNT(c.channel_key)
FROM fact_sales f LEFT JOIN dim_channel c USING (channel_key)
UNION ALL
SELECT 'revenue_non_negative', COUNT(*) = 0 FROM fact_sales WHERE revenue < 0
UNION ALL
SELECT 'margin_reconciles', COUNT(*) = 0
FROM fact_sales WHERE ABS(margin - (revenue - cost)) > 0.001;
