-- Milestone 4 optimisation (measured with E3 before and after).
-- The facility query  GET /v1/coverage/facilities/{id}  filters on facility_id + device_ts.
-- Without this index CockroachDB scans every vaccination record (a FULL SCAN in EXPLAIN).
-- STORING the two grouped columns lets the query be answered from the index alone.
CREATE INDEX IF NOT EXISTS idx_facility_time
    ON vaccination_records (facility_id, device_ts) STORING (vaccine_code, dose_no);

-- Applied by hand on 30 Nov 2026 (16:08) after E1 runs 1-3 showed one database node doing
-- almost all the work. Recorded here so the change can be repeated:
--   ALTER TABLE vaccination_records SPLIT AT VALUES
--       ('55555555-5555-5555-5555-555555555555'::UUID), ('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'::UUID);
--   ALTER TABLE vaccination_records SCATTER;
-- plus, in .env:  DATABASE_URL=...&load_balance_hosts=random   and   AGG_INTERVAL_S=60
-- plus, in %USERPROFILE%\.wslconfig: processors=6 (was 4)
