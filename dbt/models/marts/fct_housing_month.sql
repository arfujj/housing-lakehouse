-- Grain: metro and month. Growth looks up the exact earlier month, so a gap gives null and never another city's price.
select
    d.date_key, m.metro_key, v.metro_id, v.month_start, v.home_value,
    {{ growth('v.home_value', 'v1.home_value') }} as growth_1m_pct,
    {{ growth('v.home_value', 'v12.home_value') }} as growth_12m_pct,
    i.homes_for_sale,
    {{ growth('i.homes_for_sale', 'i12.homes_for_sale') }} as inventory_growth_12m_pct,
    p.days_to_pending
from {{ ref('stg_home_values') }} v
join {{ ref('dim_date') }} d using (month_start)
join {{ ref('dim_metro') }} m
    on m.metro_id = v.metro_id and v.month_start >= m.valid_from
    and (m.valid_to is null or v.month_start < m.valid_to)
left join {{ ref('stg_home_values') }} v1 on v1.metro_id = v.metro_id and v1.month_start = v.month_start - interval 1 month
left join {{ ref('stg_home_values') }} v12 on v12.metro_id = v.metro_id and v12.month_start = v.month_start - interval 12 month
left join {{ ref('stg_inventory') }} i on i.metro_id = v.metro_id and i.month_start = v.month_start
left join {{ ref('stg_inventory') }} i12 on i12.metro_id = v.metro_id and i12.month_start = v.month_start - interval 12 month
left join {{ ref('stg_days_pending') }} p on p.metro_id = v.metro_id and p.month_start = v.month_start
