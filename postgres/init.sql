CREATE TABLE IF NOT EXISTS ref_providers (
    provider_id VARCHAR(32) PRIMARY KEY,
    provider_name VARCHAR(64) NOT NULL, 
    transport_mode VARCHAR(32) NOT NULL, 
    is_electric_only BOOLEAN NOT NULL
);

INSERT INTO ref_providers (provider_id, provider_name, transport_mode, is_electric_only) 
VALUES  
    ('miles',  'Miles', 'car', False),
    ('sharenow', 'ShareNow', 'car', False),
    ('mvgrad',  'MVG Rad', 'bike', False),
    ('tier', 'TIER', 'e-scooter', True),
    ('voi', 'VOI', 'e-scooter', True)

ON CONFLICT (provider_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS ref_tariffs (
    provider_id VARCHAR(32) PRIMARY KEY REFERENCES ref_providers(provider_id), 
    unlock_fee_eur NUMERIC(6,2) NOT NULL, 
    per_min_eur NUMERIC(6,2) NOT NULL, 
    per_km_eur NUMERIC(6,2) NOT NULL, 
    currency VARCHAR(3) NOT NULL DEFAULT 'EUR'
);

INSERT INTO ref_tariffs (provider_id, unlock_fee_eur, per_min_eur, per_km_eur) 
VALUES  
    ('miles',  1.00, 0.00, 0.98),
    ('sharenow', 0.00, 0.33, 0.00),
    ('mvgrad',  0.00, 0.08, 0.00),
    ('tier', 1.00, 0.25, 0.00),
    ('voi', 1.00, 0.24, 0.00)

ON CONFLICT (provider_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS ref_munich_events (
    event_id SERIAL PRIMARY KEY,
    event_name VARCHAR(128) NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    UNIQUE (event_name, start_date)
);

INSERT INTO ref_munich_events (event_name, start_date, end_date, event_type)
VALUES  
    ('Oktoberfest 2023',  '2023-09-16', '2023-10-03', 'fest'),
    ('Oktoberfest 2024',  '2024-09-21', '2024-10-06', 'fest'),
    ('Frühlingsfest 2024', '2024-04-19', '2024-05-05', 'fest')

ON CONFLICT (event_name, start_date) DO NOTHING;


