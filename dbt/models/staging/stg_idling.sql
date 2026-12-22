SELECT year_month,
        provider_id,
        vehicle_id,
        start_time,
        toDate(start_time) as idling_date,
        toStartOfHour(start_time) as idling_hour,
        end_time,
        lat,
        lon,
        duration_sec,
        round(duration_sec / 60.0, 2) as duration_min,
        district_id
FROM {{ source('raw_silver', 'idling') }}