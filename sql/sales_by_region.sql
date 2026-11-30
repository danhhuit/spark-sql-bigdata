SELECT
    region,
    COUNT(*) AS completed_orders,
    SUM(quantity) AS total_units,
    CAST(SUM(revenue) AS BIGINT) AS total_revenue,
    ROUND(AVG(revenue), 2) AS average_order_value
FROM integrated_orders
WHERE status = 'COMPLETED'
GROUP BY region
ORDER BY total_revenue DESC, region

