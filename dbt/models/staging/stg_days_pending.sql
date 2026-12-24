select metro_id, month as month_start, value as days_to_pending
from {{ source('lake', 'days_pending') }}
where region_type = 'msa'
