-- Synthetic reference data (Annex B). Safe to re-run.
USE nidh;

-- 3,200 facilities F0001-F3200 spread over districts D001-D150
INSERT INTO facilities (facility_id, district_id, name)
SELECT 'F' || lpad(i::STRING, 4, '0'),
       'D' || lpad((((i - 1) % 150) + 1)::STRING, 3, '0'),
       'Synthetic facility ' || i::STRING
FROM generate_series(1, 3200) AS g(i)
ON CONFLICT (facility_id) DO NOTHING;

-- the two roles from the design (used by the read API in a later step)
INSERT INTO users (username, role, district_id) VALUES
    ('officer_d001', 'district_officer', 'D001'),
    ('analyst_national', 'national_analyst', NULL)
ON CONFLICT (username) DO NOTHING;

-- E3 (200 simulated dashboard users): one synthetic officer per district and 100 analysts.
INSERT INTO users (username, role, district_id)
SELECT 'officer_d' || lpad(d::STRING, 3, '0'), 'district_officer', 'D' || lpad(d::STRING, 3, '0')
FROM generate_series(1, 150) AS d
ON CONFLICT (username) DO NOTHING;
INSERT INTO users (username, role, district_id)
SELECT 'analyst_' || lpad(n::STRING, 3, '0'), 'national_analyst', NULL
FROM generate_series(1, 100) AS n
ON CONFLICT (username) DO NOTHING;

-- facility work phones for fridge alerts (synthetic: SYN-07 + facility number)
UPDATE facilities SET contact_phone = 'SYN-07' || lpad(substr(facility_id, 2), 8, '0')
WHERE contact_phone IS NULL;
