-- How reliable is each payment method?
SELECT method,
       SUM(attempts)   AS attempts,
       SUM(successful) AS successful,
       ROUND(100 * SUM(successful) / SUM(attempts), 2) AS success_rate_pct,
       SUM(collected_amount) AS collected_amount
FROM payment_success_metrics
GROUP BY method
ORDER BY success_rate_pct DESC
