select
    month as month_start,
    max(value) filter (where series = 'fed_funds') as fed_funds_rate,
    max(value) filter (where series = 'mortgage_30y') as mortgage_rate_30y,
    max(value) filter (where series = 'cpi') as cpi,
    max(value) filter (where series = 'unemployment') as unemployment_rate,
    max(value) filter (where series = 'permits') as building_permits_k
from {{ source('lake', 'economy') }}
group by 1
