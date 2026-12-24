select
    f.metro_id, m.metro, count(*) as months, stddev_samp(f.home_value) as price_spread_usd,
    stddev_samp(f.growth_1m_pct) as monthly_growth_spread_pct,
    rank() over (order by stddev_samp(f.home_value) desc) as spread_rank
from {{ ref('fct_housing_month') }} f join {{ ref('dim_metro') }} m on m.metro_id = f.metro_id and m.is_current
group by 1, 2
