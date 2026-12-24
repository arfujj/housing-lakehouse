select a.metro_id from {{ ref('dim_metro') }} a join {{ ref('dim_metro') }} b
    on a.metro_id = b.metro_id and a.metro_key <> b.metro_key
    and a.valid_from < coalesce(b.valid_to, date '9999-01-01') and b.valid_from < coalesce(a.valid_to, date '9999-01-01')
union all
select metro_id from {{ ref('dim_metro') }} group by 1 having count(*) filter (where is_current) <> 1
