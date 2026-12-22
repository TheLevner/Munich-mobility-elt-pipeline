{{ config(order_by='(year_month, district_id, provider_id, hour_of_day)') }}

with outbound as (
    select
        year_month,
        provider_id,
        provider_name,
        transport_mode,
        start_district_id as district_id,
        start_district_name as district_name,
        toHour(start_time) as hour_of_day,
        count() as outbound_trips,
        round(avg(duration_min), 2) as avg_outbound_duration_min
    from {{ ref('fct_trips') }}
    where start_district_id is not null and start_district_id != ''
    group by year_month, provider_id, provider_name, transport_mode, start_district_id, start_district_name, hour_of_day
),
inbound as (
    select
        year_month,
        provider_id,
        end_district_id as district_id,
        toHour(end_time) as hour_of_day,
        count() as inbound_trips
    from {{ ref('fct_trips') }}
    where end_district_id is not null and end_district_id != ''
    group by year_month, provider_id, end_district_id, hour_of_day
)

select
    o.year_month as year_month,
    assumeNotNull(o.district_id) as district_id,
    coalesce(nullIf(o.district_name, ''), d.district_name) as district_name,
    d.area_sq_km as area_sq_km,
    o.provider_id as provider_id,
    o.provider_name as provider_name,
    o.transport_mode as transport_mode,
    o.hour_of_day as hour_of_day,
    o.outbound_trips as outbound_trips,
    i.inbound_trips as inbound_trips,
    toInt64(i.inbound_trips) - toInt64(o.outbound_trips) as net_flow,
    o.avg_outbound_duration_min as avg_outbound_duration_min
from outbound as o
left join inbound as i
    on o.year_month = i.year_month
    and o.provider_id = i.provider_id
    and o.district_id = i.district_id
    and o.hour_of_day = i.hour_of_day
left join {{ ref('dim_districts') }} as d
    on o.district_id = d.district_id
