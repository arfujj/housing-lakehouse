select metro_id, quarter_start from {{ ref('fct_metro_quarter') }} group by 1, 2 having count(*) > 1
