-- Which categories earn the most, and what share of revenue is that?
SELECT category,
       SUM(units_sold) AS units_sold,
       SUM(revenue)    AS revenue,
       ROUND(100 * SUM(revenue) / SUM(SUM(revenue)) OVER (), 1) AS revenue_share_pct
FROM revenue_by_category
GROUP BY category
ORDER BY revenue DESC
