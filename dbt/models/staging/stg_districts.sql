select
    district_id,
    district_name,
    area_sq_km
from {{ source('raw_silver', 'districts') }}
