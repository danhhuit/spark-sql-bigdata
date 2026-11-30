SELECT
    category,
    COUNT(*) AS completed_orders,
    SUM(quantity) AS total_units,
    CAST(SUM(revenue) AS BIGINT) AS total_revenue,
    CAST(SUM(product_cost) AS DECIMAL(20, 2)) AS total_product_cost,
    CAST(SUM(profit) AS DECIMAL(20, 2)) AS total_profit,
    ROUND(SUM(profit) * 100.0 / SUM(revenue), 2) AS profit_margin_pct
FROM integrated_orders
WHERE status = 'COMPLETED'
GROUP BY category
ORDER BY total_revenue DESC, category

