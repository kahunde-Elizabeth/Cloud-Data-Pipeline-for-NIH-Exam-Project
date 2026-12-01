# Contributions

This is an individual project by Kahunde Elizabeth (DSC3219, Uganda Christian University).

I am the author of the design and its decisions, and I built, ran and tested this prototype
on my own laptop. Most of the code was written with AI assistance from my requirements, as
declared in [AI_USE.md](AI_USE.md); outside software is listed in [THIRD_PARTY.md](THIRD_PARTY.md).
The log below records what was built and tested each day.

| Date | Work done |
| --- | --- |
| 2026-11-22 | Step 1: Redpanda (3 brokers), ingestion API, Nginx load balancer, test script |
| 2026-11-22 | Step 2: CockroachDB (3 nodes), schema and seed data, processor (validation, skew flag, dedup, rejects, DLQ) |
| 2026-11-22 | Step 3: aggregator with lease, Valkey cache, read API (roles + audit log), Prometheus + Grafana dashboard, processor lag metric, read-path check script |
| 2026-11-23 | Step 4: Mosquitto, sensor bridge (ack after Redpanda confirms), sensor aggregator (1-min windows, 2-8 C alerts, Last Will, silence check, alert outbox), 160-sensor simulator with faults, alerts endpoint, cold-chain dashboard |
| 2026-11-23 | Step 5: mock SMS gateway, SMS sender (alert SMS, consent-only dose reminders, monthly cap, retries with expiry, cancel if dose given), encrypted caregiver phones, SMS dashboard |
| 2026-11-23 | Step 6: load generator (Annex A3 profiles E1/E2/step-stress/steady/E6, Annex B data, sent/ack logs), reconcile (Annex C), MCV vaccine code, administered_at column |
| 2026-11-30 | Milestone 3 finishing: README sections on partition keys and consistency settings and on departures from the Milestone 1 design; licences verified in THIRD_PARTY.md; AI_USE.md |
| 2026-11-30 | Milestone 4 tools: experiment script (E1-E6, D1, faults F1-F6, supervised session, detection/recovery timing), concurrent-edit conflict policy in the processor, facility endpoint, 200 dashboard users, E6 conflict checker, facility index optimisation |
