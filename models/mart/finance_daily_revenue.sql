{{ config(
  materialized='table'
)}}

SELECT 
	CAST(co.created_at AT TIME ZONE 'UTC' AS DATE) AS order_date,
	p.payment_method,
	COUNT(DISTINCT co.id) AS order_count,
	SUM(p.amount * 0.01) AS amount
FROM {{ ref('orders') }} co
	JOIN {{ ref('payments') }} p ON co.id = p.order_id AND p.status = 'success'
	LEFT JOIN {{ ref('customers') }} c ON co.user_id = c.id
WHERE co.status != 'returned'
	AND COALESCE(c.is_test, FALSE) = FALSE
GROUP BY 1, 2
