with product_sales as (
    select
        p.category,
        p.product_id,
        p.product_name,
        sum(f.total_amount) as revenue,
        sum(f.quantity) as units_sold
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_product') }} p on f.product_id = p.product_id
    group by p.category, p.product_id, p.product_name
), ranked as (
    select
        *,
        row_number() over (
            partition by category
            order by revenue desc, product_name, product_id
        ) as rank_in_category
    from product_sales
)
select *
from ranked
where rank_in_category <= 5
order by category, rank_in_category
