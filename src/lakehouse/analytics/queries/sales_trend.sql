-- Daily revenue with its seven-day moving average.
SELECT order_date,
       orders_count,
       revenue,
       ROUND(AVG(revenue) OVER (ORDER BY order_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2)
         AS revenue_7d_average
FROM daily_sales
ORDER BY order_date DESC
LIMIT 14
