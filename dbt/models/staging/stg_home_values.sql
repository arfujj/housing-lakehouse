select metro_id, metro, state, size_rank, month as month_start, value as home_value
from {{ source('lake', 'home_values') }}
where region_type = 'msa'
