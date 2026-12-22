{{ config(order_by='district_id') }}

SELECT district_id, 
district_name, 
area_sq_km 
FROM {{ ref('stg_districts') }}