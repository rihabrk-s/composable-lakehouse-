-- The ten customers with the highest lifetime revenue.
SELECT customer_id, country, segment, orders_count, lifetime_revenue, last_order_at
FROM orders_by_customer
ORDER BY lifetime_revenue DESC, customer_id
LIMIT 10
