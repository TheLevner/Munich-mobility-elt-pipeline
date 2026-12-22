{{ config(order_by='(provider_id, vehicle_id)') }}

SELECT v.provider_id, 
        p.provider_name, 
        p.transport_mode, 
        v.vehicle_id, 
        v.vehicle_type, 
        v.fuel_type, 
        v.color, 
        v.first_seen_at, 
        v.last_seen_at
FROM {{ ref('stg_vehicles') }} as v
LEFT JOIN {{ ref('stg_providers') }} as p
    ON v.provider_id = p.provider_id