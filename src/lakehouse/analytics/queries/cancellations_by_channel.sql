-- Are orders from one channel cancelled more often?
SELECT channel,
       SUM(orders_count)     AS orders_count,
       SUM(cancelled_orders) AS cancelled_orders,
       ROUND(100 * SUM(cancelled_orders) / SUM(orders_count), 2) AS cancellation_rate_pct
FROM cancellation_metrics
GROUP BY channel
ORDER BY cancellation_rate_pct DESC
