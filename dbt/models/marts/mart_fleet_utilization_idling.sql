{{ config(order_by='(year_month, provider_id, fuel_type, district_id)') }}

with trip_stats as (
    select
        year_month,
        provider_id,
        provider_name,
        transport_mode,
        fuel_type,
        coalesce(nullIf(start_district_id, ''), 'OUTSIDE_MUNICH') as district_id,
        coalesce(nullIf(start_district_name, ''), 'Outside Munich') as district_name,
        count() as trips_count,
        sum(duration_sec) as total_trip_sec,
        uniqExact(vehicle_id) as moving_vehicles
    from {{ ref('fct_trips') }}
    group by year_month, provider_id, provider_name, transport_mode, fuel_type, district_id, district_name
),
idling_stats as (
    select
        year_month,
        provider_id,
        fuel_type,
        coalesce(nullIf(district_id, ''), 'OUTSIDE_MUNICH') as district_id,
        count() as idling_events,
        sum(duration_sec) as total_idling_sec,
        round(avg(duration_min), 2) as avg_idling_min,
        uniqExact(vehicle_id) as idle_vehicles
    from {{ ref('fct_idling') }}
    group by year_month, provider_id, fuel_type, district_id
)

select
    t.year_month as year_month,
    t.provider_id as provider_id,
    t.provider_name as provider_name,
    t.transport_mode as transport_mode,
    t.fuel_type as fuel_type,
    t.district_id as district_id,
    t.district_name as district_name,
    t.trips_count as trips_count,
    i.idling_events as idling_events,
    t.moving_vehicles as moving_vehicles,
    i.idle_vehicles as idle_vehicles,
    round(t.total_trip_sec / 3600.0, 2) as total_trip_hours,
    round(i.total_idling_sec / 3600.0, 2) as total_idling_hours,
    i.avg_idling_min as avg_idling_min,
    round(
        if(
            t.total_trip_sec + i.total_idling_sec > 0,
            100.0 * t.total_trip_sec / (t.total_trip_sec + i.total_idling_sec),
            0.0
        ),
        2
    ) as utilization_pct
from trip_stats as t
left join idling_stats as i
    on t.year_month = i.year_month
    and t.provider_id = i.provider_id
    and t.fuel_type = i.fuel_type
    and t.district_id = i.district_id
