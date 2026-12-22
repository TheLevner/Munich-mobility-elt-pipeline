select
    event_id,
    event_name,
    start_date,
    end_date,
    event_type
from {{ source('raw_silver', 'events') }}
