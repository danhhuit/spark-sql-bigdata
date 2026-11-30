SELECT
    status,
    COUNT(*) AS total_orders,
    SUM(quantity) AS total_units,
    SUM(revenue) AS total_order_value
FROM orders_silver
GROUP BY status
ORDER BY status
