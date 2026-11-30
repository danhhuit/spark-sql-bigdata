SELECT
    year_month AS sales_month,
    COUNT(*) AS completed_orders,
    SUM(quantity) AS total_units,
    SUM(revenue) AS total_revenue,
    ROUND(AVG(revenue), 2) AS average_order_value
FROM orders_silver
WHERE status = 'COMPLETED'
GROUP BY year_month
ORDER BY sales_month

