-- LAG compares observed months; add a month spine if missing months must be zero.
with monthly as (
    select d.ym, sum(f.total_amount) as revenue
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }} d on f.date_key = d.date_key
    group by d.ym
), previous as (
    select
        *,
        lag(revenue) over (order by ym) as previous_month_revenue
    from monthly
)
select
    ym,
    revenue,
    previous_month_revenue,
    revenue - previous_month_revenue as revenue_change,
    round(
        100.0 * (revenue - previous_month_revenue)
        / nullif(previous_month_revenue, 0), 2
    ) as revenue_growth_pct
from previous
order by ym
