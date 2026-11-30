with customer_sales as (
    select
        c.customer_id,
        c.customer_name,
        c.region,
        sum(f.total_amount) as total_spending,
        count(distinct f.order_id) as order_count
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
    group by c.customer_id, c.customer_name, c.region
)
select
    *,
    row_number() over (
        order by total_spending desc, customer_id
    ) as customer_rank
from customer_sales
order by customer_rank
