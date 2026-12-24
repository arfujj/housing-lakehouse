-- The fact table must hold exactly the months Zillow published. Fewer means a bad join, more means filled gaps.
select 1 where (select count(*) from {{ ref('fct_housing_month') }}) <> (select count(*) from {{ ref('stg_home_values') }})
