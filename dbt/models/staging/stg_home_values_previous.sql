select metro_id, month as month_start, value as home_value
from {{ source('lake', 'home_values_previous') }}
where region_type = 'msa'
