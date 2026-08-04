-- Desempeño ejecutivo por producto.
SELECT product, revenue, margin, units, margin_rate
FROM mart_product_performance
ORDER BY revenue DESC;

-- Tendencia diaria y margen porcentual.
SELECT
    order_date,
    revenue,
    margin,
    ROUND(margin / NULLIF(revenue, 0), 4) AS margin_rate,
    orders,
    customers
FROM mart_daily_sales
ORDER BY order_date;

-- Canales con mejor contribución.
SELECT
    c.channel,
    ROUND(SUM(f.revenue), 2) AS revenue,
    ROUND(SUM(f.margin), 2) AS margin,
    COUNT(DISTINCT f.order_id) AS orders
FROM fact_sales f
JOIN dim_channel c USING (channel_key)
GROUP BY c.channel
ORDER BY margin DESC;

-- Controles fallidos.
SELECT check_name, passed
FROM data_quality_results
WHERE NOT passed;
