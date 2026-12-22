{{ config(order_by='provider_id') }}

SELECT p.provider_id, 
        provider_name, 
        transport_mode, 
        is_electric_only,
        unlock_fee_eur, 
        per_min_eur, 
        per_km_eur, 
        currency
FROM {{ ref('stg_providers') }} p
LEFT JOIN {{ ref('stg_tariffs') }} t
    ON p.provider_id = t.provider_id