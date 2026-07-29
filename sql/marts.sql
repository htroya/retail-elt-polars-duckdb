CREATE OR REPLACE TABLE dim_customer AS
SELECT
    ROW_NUMBER() OVER (ORDER BY customer_id) AS customer_key,
    customer_id
FROM (SELECT DISTINCT customer_id FROM read_parquet($curated_path));

CREATE OR REPLACE TABLE dim_product AS
SELECT
    ROW_NUMBER() OVER (ORDER BY product) AS product_key,
    product
FROM (SELECT DISTINCT product FROM read_parquet($curated_path));

CREATE OR REPLACE TABLE dim_channel AS
SELECT
    ROW_NUMBER() OVER (ORDER BY channel) AS channel_key,
    channel
FROM (SELECT DISTINCT channel FROM read_parquet($curated_path));

CREATE OR REPLACE TABLE fact_sales AS
SELECT
    CAST(s.order_id AS BIGINT) AS order_id,
    CAST(s.order_date AS DATE) AS order_date,
    c.customer_key,
    p.product_key,
    ch.channel_key,
    CAST(s.quantity AS INTEGER) AS quantity,
    CAST(s.unit_price AS DOUBLE) AS unit_price,
    CAST(s.unit_cost AS DOUBLE) AS unit_cost,
    CAST(s.revenue AS DOUBLE) AS revenue,
    CAST(s.cost AS DOUBLE) AS cost,
    CAST(s.margin AS DOUBLE) AS margin,
    s.batch_id,
    s.source_file,
    s.ingested_at
FROM read_parquet($curated_path) s
JOIN dim_customer c USING (customer_id)
JOIN dim_product p USING (product)
JOIN dim_channel ch USING (channel);

CREATE OR REPLACE TABLE mart_daily_sales AS
SELECT
    order_date,
    ROUND(SUM(revenue), 2) AS revenue,
    ROUND(SUM(margin), 2) AS margin,
    COUNT(DISTINCT order_id) AS orders,
    COUNT(DISTINCT customer_key) AS customers,
    ROUND(SUM(margin) / NULLIF(SUM(revenue), 0), 4) AS margin_rate
FROM fact_sales
GROUP BY order_date
ORDER BY order_date;

CREATE OR REPLACE TABLE mart_product_performance AS
SELECT
    p.product,
    ROUND(SUM(f.revenue), 2) AS revenue,
    ROUND(SUM(f.margin), 2) AS margin,
    SUM(f.quantity) AS units,
    COUNT(DISTINCT f.customer_key) AS customers,
    ROUND(SUM(f.margin) / NULLIF(SUM(f.revenue), 0), 4) AS margin_rate
FROM fact_sales f
JOIN dim_product p USING (product_key)
GROUP BY p.product
ORDER BY revenue DESC;

CREATE OR REPLACE TABLE mart_channel_performance AS
SELECT
    c.channel,
    ROUND(SUM(f.revenue), 2) AS revenue,
    ROUND(SUM(f.margin), 2) AS margin,
    COUNT(*) AS orders,
    COUNT(DISTINCT f.customer_key) AS customers,
    ROUND(AVG(f.revenue), 2) AS average_order_value
FROM fact_sales f
JOIN dim_channel c USING (channel_key)
GROUP BY c.channel
ORDER BY revenue DESC;

CREATE OR REPLACE TABLE mart_customer_value AS
SELECT
    c.customer_id,
    COUNT(*) AS orders,
    COUNT(DISTINCT f.product_key) AS products,
    ROUND(SUM(f.revenue), 2) AS lifetime_revenue,
    ROUND(SUM(f.margin), 2) AS lifetime_margin,
    MAX(f.order_date) AS last_order_date,
    NTILE(5) OVER (ORDER BY SUM(f.revenue) DESC) AS value_quintile
FROM fact_sales f
JOIN dim_customer c USING (customer_key)
GROUP BY c.customer_id;

CREATE TABLE IF NOT EXISTS etl_run (
    run_id VARCHAR,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    status VARCHAR,
    input_rows BIGINT,
    accepted_rows BIGINT,
    rejected_rows BIGINT,
    duration_seconds DOUBLE
);
