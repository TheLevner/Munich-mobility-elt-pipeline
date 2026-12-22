select
    provider_id,
    provider_name,
    transport_mode,
    is_electric_only
from {{ source('raw_silver', 'providers') }}
