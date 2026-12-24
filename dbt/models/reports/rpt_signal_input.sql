-- Features known in each month, and the growth over the following 12 months. Only this table looks ahead.
select
    f.metro_id, f.month_start, f.growth_12m_pct,
    {{ growth('f.home_value', 'b.home_value') }} * 4 as growth_3m_annual_pct,
    f.inventory_growth_12m_pct,
    {{ growth('n.home_value', 'f.home_value') }} as next_12m_pct,
    ntile(5) over (partition by f.month_start order by f.inventory_growth_12m_pct, f.metro_id) as inventory_group
from {{ ref('fct_housing_month') }} f
join {{ ref('fct_housing_month') }} n on n.metro_id = f.metro_id and n.month_start = f.month_start + interval 12 month
join {{ ref('fct_housing_month') }} b on b.metro_id = f.metro_id and b.month_start = f.month_start - interval 3 month
where f.inventory_growth_12m_pct is not null and f.growth_12m_pct is not null
