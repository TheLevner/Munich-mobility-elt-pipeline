{{ config(
    order_by='(provider_id, idling_hour, vehicle_id)',
    partition_by='year_month'
) }}

select
    i.year_month as year_month,
    i.provider_id as provider_id,
    p.provider_name as provider_name,
    p.transport_mode as transport_mode,
    i.vehicle_id as vehicle_id,
    v.vehicle_type as vehicle_type,
    coalesce(v.fuel_type, 'UNKNOWN') as fuel_type,
    i.start_time as start_time,
    i.end_time as end_time,
    i.idling_date as idling_date,
    i.idling_hour as idling_hour,
    i.lat as lat,
    i.lon as lon,
    nullIf(i.district_id, '') as district_id,
    nullIf(d.district_name, '') as district_name,
    i.duration_sec as duration_sec,
    i.duration_min as duration_min
from {{ ref('stg_idling') }} as i
left join {{ ref('dim_providers') }} as p
    on i.provider_id = p.provider_id
left join {{ ref('dim_vehicles') }} as v
    on i.provider_id = v.provider_id and i.vehicle_id = v.vehicle_id
left join {{ ref('dim_districts') }} as d
    on i.district_id = d.district_id
