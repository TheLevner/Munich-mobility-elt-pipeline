{{ config(order_by='weather_hour') }}

with events_expanded as (
    select
        addDays(start_date, arrayJoin(range(0, toUInt32(dateDiff('day', start_date, end_date) + 1)))) as event_date,
        any(event_name) as event_name,
        any(event_type) as event_type
    from {{ ref('stg_events') }}
    group by event_date
)

select
    w.year_month as year_month,
    w.weather_hour as weather_hour,
    w.weather_date as weather_date,
    toHour(w.weather_hour) as hour_of_day,
    toDayOfWeek(w.weather_date) as day_of_week,
    if(toDayOfWeek(w.weather_date) in (6, 7), true, false) as is_weekend,
    if(h.holiday_date > toDate('1970-01-01'), true, false) as is_holiday,
    nullIf(h.holiday_name, '') as holiday_name,
    if(e.event_date > toDate('1970-01-01'), true, false) as is_city_event,
    nullIf(e.event_name, '') as event_name,
    w.temperature_c as temperature_c,
    w.precipitation_mm as precipitation_mm,
    w.rain_mm as rain_mm,
    w.snowfall_cm as snowfall_cm,
    w.wind_speed_kmh as wind_speed_kmh,
    w.is_rain as is_rain,
    w.is_snow as is_snow,
    w.temp_bucket as temp_bucket
from {{ ref('stg_weather') }} as w
left join {{ ref('stg_holidays') }} as h
    on w.weather_date = h.holiday_date
left join events_expanded as e
    on w.weather_date = e.event_date
