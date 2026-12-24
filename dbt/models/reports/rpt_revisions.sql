-- How each metro's published history changed between the previous Zillow release and the current one.
with both_versions as (
    select metro_id, month_start, p.home_value as old_value, c.home_value as new_value, c.home_value / p.home_value as factor
    from {{ ref('stg_home_values_previous') }} p join {{ ref('stg_home_values') }} c using (metro_id, month_start)
)
select
    metro_id, m.metro, m.size_rank, count(*) as months_compared,
    100 * (median(factor) - 1) as change_pct,
    max(factor) - min(factor) < 1e-9 as same_factor_every_month,
    count(*) filter (where abs(factor - 1) > 0.01) as months_moved_over_1pct,
    arg_max(old_value, month_start) as old_latest, arg_max(new_value, month_start) as new_latest
from both_versions join {{ ref('dim_metro') }} m using (metro_id)
where m.is_current
group by 1, 2, 3
