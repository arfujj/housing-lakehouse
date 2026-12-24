-- Group 1 had the biggest drop in homes for sale that month, group 5 the biggest rise.
select
    coalesce(cast(year(month_start) as varchar), 'All') as start_year, inventory_group,
    count(*) as metro_months, median(growth_12m_pct) as growth_before_pct, median(next_12m_pct) as growth_after_pct,
    avg(cast(next_12m_pct < 0 as integer)) * 100 as share_falling_pct
from {{ ref('rpt_signal_input') }}
group by grouping sets ((year(month_start), inventory_group), (inventory_group))
