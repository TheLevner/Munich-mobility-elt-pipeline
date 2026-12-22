{{ config(order_by='(year_month, provider_id, fuel_type)') }}

select
    year_month,
    provider_id,
    provider_name,
    transport_mode,
    fuel_type,
    count() as trips_count,
    uniqExact(vehicle_id) as active_vehicles,
    round(count() / nullIf(uniqExact(vehicle_id), 0), 2) as trips_per_vehicle,
    round(sum(duration_min), 2) as total_duration_min,
    round(sum(distance_km), 2) as total_distance_km,
    round(sum(estimated_revenue_eur), 2) as total_estimated_revenue_eur,
    round(avg(estimated_revenue_eur), 2) as avg_revenue_per_trip_eur,
    round(sum(estimated_revenue_eur) / nullIf(uniqExact(vehicle_id), 0), 2) as revenue_per_vehicle_eur
from {{ ref('fct_trips') }}
group by
    year_month,
    provider_id,
    provider_name,
    transport_mode,
    fuel_type
