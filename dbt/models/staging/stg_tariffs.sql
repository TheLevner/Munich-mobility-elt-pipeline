SELECT provider_id,
        toFloat64(unlock_fee_eur) as unlock_fee_eur,
        toFloat64(per_min_eur) as per_min_eur,
        toFloat64(per_km_eur) as per_km_eur,
        currency
FROM {{ source('raw_silver', 'tariffs') }}