-- Business check: trips must have positive duration and non-negative distance and revenue
select
    provider_id,
    vehicle_id,
    start_time,
    duration_sec,
    distance_km,
    estimated_revenue_eur
from {{ ref('fct_trips') }}
where duration_sec <= 0
   or distance_km < 0
   or estimated_revenue_eur < 0
