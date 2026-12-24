select metro_id, month as month_start, value as homes_for_sale
from {{ source('lake', 'inventory') }}
where region_type = 'msa'
