select metro_id, month_start from {{ ref('fct_housing_month') }} group by 1, 2 having count(*) > 1
