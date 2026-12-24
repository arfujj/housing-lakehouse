-- Grain: metro and quarter. months_seen shows how complete each quarter is.
select
    metro_id,
    cast(date_trunc('quarter', month_start) as date) as quarter_start,
    avg(home_value) as avg_home_value,
    arg_max(metro_key, month_start) as metro_key,
    avg(growth_12m_pct) as avg_growth_12m_pct,
    cast(count(*) as integer) as months_seen
from {{ ref('fct_housing_month') }}
group by 1, 2
