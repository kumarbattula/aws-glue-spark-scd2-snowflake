SELECT customer_id, COUNT(*) 
FROM customer_dim
WHERE is_current = TRUE
GROUP BY customer_id
HAVING COUNT(*) > 1;
