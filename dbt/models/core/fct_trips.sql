{{ config(order_by='(provider_id, trip_hour, vehicle_id)', partition_by='year_month') }}

SELECT t.year_month,
    t.provider_id as provider_id,
    p.provider_name as provider_name,
    p.transport_mode as transport_mode,
    t.vehicle_id as vehicle_id,
    v.vehicle_type as vehicle_type,
    coalesce(v.fuel_type, 'UNKNOWN') as fuel_type,
    t.start_time,
    t.end_time,
    t.trip_date,
    t.trip_hour,
    t.start_lat,
    t.start_lon,
    t.end_lat,
    t.end_lon,
    nullIf(t.start_district_id, '') as start_district_id,
    nullIf(sd.district_name, '') as start_district_name,
    nullIf(t.end_district_id, '') as end_district_id,
    nullIf(ed.district_name, '') as end_district_name,
    t.duration_sec,
    t.duration_min,
    t.distance_km,
    t.avg_speed_kmh,
    round(
        coalesce(p.unlock_fee_eur, 0)
        + (t.duration_sec / 60.0) * coalesce(p.per_min_eur, 0)
        + t.distance_km * coalesce(p.per_km_eur, 0),
        2
    ) as estimated_revenue_eur
FROM {{ ref('stg_trips') }} as t
LEFT JOIN {{ ref('dim_providers') }} as p
    ON t.provider_id = p.provider_id
LEFT JOIN {{ ref('dim_vehicles') }} as v
    ON t.provider_id = v.provider_id AND t.vehicle_id = v.vehicle_id
LEFT JOIN {{ ref('dim_districts') }} as sd
    ON t.start_district_id = sd.district_id
LEFT JOIN {{ ref('dim_districts') }} as ed
    ON t.end_district_id = ed.district_id