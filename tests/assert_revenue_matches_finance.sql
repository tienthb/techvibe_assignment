-- Returns every date and payment method where our numbers differ from Finance's.
{{ config(severity='warn') }}

with finance as (
    select order_date, payment_method, order_count, amount
    from {{ ref('finance_reference') }}
),

ours as (
    select order_date, payment_method, order_count, cast(amount as decimal(18, 2)) as amount
    from {{ ref('finance_daily_revenue') }}
    where order_date between (select min(order_date) from finance)
                         and (select max(order_date) from finance)
)

select
    coalesce(f.order_date, o.order_date) as order_date,
    coalesce(f.payment_method, o.payment_method) as payment_method,
    f.order_count as finance_order_count,
    o.order_count as our_order_count,
    f.amount as finance_amount,
    o.amount as our_amount
from finance f
full outer join ours o
    on f.order_date = o.order_date
   and f.payment_method = o.payment_method
where f.order_count is distinct from o.order_count
   or f.amount is distinct from o.amount
