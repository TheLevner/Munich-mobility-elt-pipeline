SELECT provider_id,
        vehicle_id,
        vehicle_type,
        upper(coalesce(fuel_type, 'UNKNOWN')) as fuel_type,
        color,
        first_seen_at,
        last_seen_at
FROM {{ source('raw_silver', 'vehicles') }}