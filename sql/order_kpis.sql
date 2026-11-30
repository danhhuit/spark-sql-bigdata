SELECT
    COUNT(*) AS total_clean_orders,
    SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed_orders,
    SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_orders,
    SUM(CASE WHEN status = 'PROCESSING' THEN 1 ELSE 0 END) AS processing_orders,
    SUM(CASE WHEN status = 'COMPLETED' THEN quantity ELSE 0 END) AS completed_units,
    SUM(CASE WHEN status = 'COMPLETED' THEN revenue ELSE 0 END) AS completed_revenue,
    ROUND(AVG(CASE WHEN status = 'COMPLETED' THEN revenue END), 2) AS average_completed_order_value
FROM orders_silver
