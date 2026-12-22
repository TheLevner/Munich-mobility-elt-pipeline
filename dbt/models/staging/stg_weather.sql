SELECT year_month,
        toStartOfHour(weather_hour) as weather_hour,
        toDate(weather_hour) as weather_date,
        temperature_c,
        precipitation_mm,
        rain_mm,
        snowfall_cm,
        wind_speed_kmh,
        is_rain,
        is_snow,
        temp_bucket
FROM {{ source('raw_silver', 'weather') }}