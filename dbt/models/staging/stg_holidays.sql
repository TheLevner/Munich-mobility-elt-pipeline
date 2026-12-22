select
    holiday_date,
    holiday_name,
    is_nationwide
from {{ source('raw_silver', 'holidays') }}
