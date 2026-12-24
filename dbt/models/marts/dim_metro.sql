-- SCD Type 2. One row per metro for each stretch of time it stayed in the same price tier.
-- The tier is set from the first month seen each year, so no month depends on prices that come after it.
with first_month as (
    select metro_id, home_value, month_start, year(month_start) as yr
    from {{ ref('stg_home_values') }}
    qualify row_number() over (partition by metro_id, year(month_start) order by month_start) = 1
),
tiered as (
    select metro_id, month_start,
        case ntile(3) over (partition by yr order by home_value, metro_id)
            when 1 then 'Low' when 2 then 'Mid' else 'High' end as price_tier
    from first_month
),
changes as (
    select * from tiered
    qualify price_tier is distinct from lag(price_tier) over (partition by metro_id order by month_start)
),
names as (
    select distinct on (metro_id) metro_id, metro, state, size_rank
    from {{ ref('stg_home_values') }} order by metro_id, month_start desc
),
spans as (
    select *, lead(month_start) over (partition by metro_id order by month_start) as next_change from changes
)
select
    md5(s.metro_id || '|' || s.month_start) as metro_key,
    s.metro_id, n.metro, n.state, n.size_rank, s.price_tier,
    s.month_start as valid_from,
    s.next_change as valid_to,
    s.next_change is null as is_current
from spans s join names n using (metro_id)
