-- Grain: one region per observed transaction month.
select
    c.region,
    d.ym,
    sum(f.total_amount) as revenue,
    sum(f.quantity) as units_sold,
    count(distinct f.order_id) as order_count
from {{ ref('fact_sales') }} f
join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
join {{ ref('dim_date') }} d on f.date_key = d.date_key
group by c.region, d.ym
order by d.ym, c.region
