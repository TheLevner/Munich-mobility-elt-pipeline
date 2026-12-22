{{ config(order_by='(year_month, weather_hour, provider_id)') }}

select
    t.year_month as year_month,
    t.trip_hour as weather_hour,
    t.trip_date as trip_date,
    c.hour_of_day as hour_of_day,
    c.day_of_week as day_of_week,
    c.is_weekend as is_weekend,
    c.is_holiday as is_holiday,
    c.holiday_name as holiday_name,
    c.is_city_event as is_city_event,
    c.event_name as event_name,
    c.temperature_c as temperature_c,
    c.temp_bucket as temp_bucket,
    c.is_rain as is_rain,
    c.is_snow as is_snow,
    c.wind_speed_kmh as wind_speed_kmh,
    t.provider_id as provider_id,
    t.provider_name as provider_name,
    t.transport_mode as transport_mode,
    count() as trips_count,
    uniqExact(t.vehicle_id) as active_vehicles,
    round(avg(t.duration_min), 2) as avg_duration_min,
    round(avg(t.distance_km), 2) as avg_distance_km,
    round(sum(t.distance_km), 2) as total_distance_km,
    round(sum(t.estimated_revenue_eur), 2) as total_estimated_revenue_eur
from {{ ref('fct_trips') }} as t
left join {{ ref('dim_calendar_weather') }} as c
    on t.trip_hour = c.weather_hour
group by
    t.year_month,
    t.trip_hour,
    t.trip_date,
    c.hour_of_day,
    c.day_of_week,
    c.is_weekend,
    c.is_holiday,
    c.holiday_name,
    c.is_city_event,
    c.event_name,
    c.temperature_c,
    c.temp_bucket,
    c.is_rain,
    c.is_snow,
    c.wind_speed_kmh,
    t.provider_id,
    t.provider_name,
    t.transport_mode
