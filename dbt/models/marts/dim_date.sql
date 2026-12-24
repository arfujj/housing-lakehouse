with bounds as (select min(month_start) as lo, max(month_start) as hi from {{ ref('stg_home_values') }})
select
    cast(strftime(m, '%Y%m') as integer) as date_key,
    cast(m as date) as month_start,
    cast(year(m) as integer) as year,
    cast(quarter(m) as integer) as quarter,
    cast(month(m) as integer) as month_number,
    month(m) between 4 and 8 as is_peak_season
from bounds, unnest(generate_series(cast(lo as timestamp), cast(hi as timestamp), interval 1 month)) as t(m)
