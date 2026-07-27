CREATE OR REPLACE TABLE fact_sales AS
SELECT
    CAST(order_id AS BIGINT) AS order_id,
    CAST(order_date AS DATE) AS order_date,
    customer_id,
    product,
    channel,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(unit_price AS DOUBLE) AS unit_price,
    CAST(unit_cost AS DOUBLE) AS unit_cost,
    CAST(revenue AS DOUBLE) AS revenue,
    CAST(cost AS DOUBLE) AS cost,
    CAST(margin AS DOUBLE) AS margin
FROM read_parquet($curated_path);

CREATE OR REPLACE TABLE mart_daily_sales AS
SELECT
    order_date,
    ROUND(SUM(revenue), 2) AS revenue,
    ROUND(SUM(margin), 2) AS margin,
    COUNT(DISTINCT order_id) AS orders,
    COUNT(DISTINCT customer_id) AS customers
FROM fact_sales
GROUP BY order_date
ORDER BY order_date;

CREATE OR REPLACE TABLE mart_product_performance AS
SELECT
    product,
    ROUND(SUM(revenue), 2) AS revenue,
    ROUND(SUM(margin), 2) AS margin,
    SUM(quantity) AS units,
    ROUND(SUM(margin) / NULLIF(SUM(revenue), 0), 4) AS margin_rate
FROM fact_sales
GROUP BY product
ORDER BY revenue DESC;
