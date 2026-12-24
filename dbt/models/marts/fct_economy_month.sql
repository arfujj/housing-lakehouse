-- Grain: month. A month the government never published stays empty.
select
    d.date_key, e.month_start, e.fed_funds_rate, e.mortgage_rate_30y, e.unemployment_rate, e.building_permits_k,
    {{ growth('e.cpi', 'y.cpi') }} as inflation_12m_pct
from {{ ref('stg_economy') }} e
join {{ ref('dim_date') }} d using (month_start)
left join {{ ref('stg_economy') }} y on y.month_start = e.month_start - interval 12 month
