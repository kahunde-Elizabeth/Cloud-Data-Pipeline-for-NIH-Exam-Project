# NIDH prototype: National Immunisation Data Hub (DSC3219)

A scaled-down, fault-tolerant data pipeline for vaccination records and fridge sensors,
built for the DSC3219 Cloud and Distributed Computing project.

- **Test machine:** HP EliteBook 840 G6, Intel i5-8365U (4 cores / 8 threads), 8 GB RAM
  (Docker/WSL capped at 4.8 GB), Windows 11 Pro with Docker Desktop (WSL 2).
- **Scale divisor:** k = 20 (Annex A standard is a 16 GB machine; this one has 8 GB).
- **Synthetic data only** (Annex B): child IDs start with `SYN-`, no real people.

## Single start command

```
docker compose up -d --build
```

First run downloads images and builds the API, so it takes a few minutes.
Stop with `docker compose stop` (keeps everything), `docker compose down` (removes the containers,
keeps the data) or `docker compose down -v` (**wipes all data**).

## What is built (Milestone 3)

| Service | Containers | Zone | Purpose |
| --- | --- | --- | --- |
| Redpanda | `redpanda-0`, `-1`, `-2` | zone-a, b, c | The stream: 3 brokers, every topic replicated 3 times (Raft) |
| Topic setup | `topics-init` (runs once, then exits) | edge | Creates `vaccinations` (6 partitions), `sensor-readings`, `rejects`, `dlq` |
| Ingestion API | `ingest-api-1`, `-2` | zone-a, b | FastAPI batch endpoint `POST /v1/batches`, up to 500 records |
| Load balancer | `nginx` (port 8080) | edge | Spreads uploads over both APIs; per-device rate limit (429) |
| Redpanda Console | `console` (port 8088) | edge | Web page to watch messages arrive |
| CockroachDB | `roach-0`, `-1`, `-2` | zone-a, b, c | The database: 3 nodes, every range copied 3 times, majority (Raft) commits. Admin page http://localhost:8089 |
| Database setup | `db-init` (runs once, then exits) | edge | Joins the nodes into one cluster, loads `db/schema.sql` and `db/seed.sql` (3,200 synthetic facilities, 2 users) |
| Processor | `processor-1`, `-2` | zone-a, b | Reads `vaccinations`; validates, flags clock skew, skips duplicates, stores in one transaction, then commits the offset |
| Cache | `cache` (Valkey) | zone-c | Ready-made dashboard answers, kept 45 s, refreshed every 15 s. Memory only |
| Aggregator | `aggregator-1`, `-2` | zone-a, b | Every 15 s counts doses per district, vaccine, dose and week into `district_coverage` and the cache. Only the lease holder writes |
| Read API | `read-api-1`, `-2` | zone-a, b | `GET /v1/coverage/...` behind Nginx; two roles; every read written to `audit_log` |
| Prometheus | `prometheus` (port 9090) | edge | Collects the metrics of every service, Redpanda and CockroachDB every 10 s |
| Grafana | `grafana` (port 3000) | edge | The dashboard "NIDH pipeline": http://localhost:3000 (view without login) |
| MQTT broker | `mosquitto` | zone-c | Receives fridge readings (QoS 1) and each sensor's Last Will. Stand-in for the 3 EMQX nodes |
| Sensor bridge | `sensor-bridge-1`, `-2` | zone-a, b | MQTT -> `sensor-readings` topic; acknowledges to MQTT only after Redpanda confirms |
| Sensor aggregator | `sensor-agg-1`, `-2` | zone-a, b | 1-minute windows, 2-8 C alerts, offline detection, alert log + `alerts` topic |
| Sensor simulator | `sensor-sim` (port 8091) | edge | 160 synthetic fridges, one reading a minute each; fault control for tests |
| SMS gateway (mock) | `sms-gateway` (port 8092) | edge | Behaves like a paid provider (fails 1 in 20, sometimes slow, UGX 30 each) but sends nothing |
| SMS sender | `sms-sender-1`, `-2` | zone-a, b | Fridge-alert SMS from the `alerts` topic; one dose reminder per due dose, consent only, monthly cap |
| Load generator | `generator` (tool, run on demand) | edge | Annex A3 load profiles, Annex B data, `sent.log` / `ack.log` (Annex C) |
| Reconcile | `reconcile` (tool, run on demand) | edge | Annex C: drain, then Lost / Phantom / Logical duplicates, with the exact queries |

### How the ingestion API behaves

1. Checks the batch: 1 to 500 records, each with a UUID `record_id` (the idempotency key).
2. Rate limits each device; when busy it answers **429** with a `Retry-After` header.
3. Sends every record to the `vaccinations` topic, keyed by `record_id`, adding the server's
   `received_at` time (the tablet's `device_ts` is kept unchanged).
4. Replies **200 only after Redpanda confirms the whole batch with `acks=all`**, meaning a
   majority (2 of 3 brokers) has written it. This is the acknowledgement point.
5. If Redpanda cannot confirm, it replies **503**, so the tablet keeps the batch and resends.
   Resending is safe because duplicates are skipped later by `record_id`.

### How the processor behaves (the checks in the data-flow diagram)

1. **Valid format?** Wrong IDs, unknown vaccine, dose outside 1-5, unknown facility, or a
   vaccination dated before the child's birth: sent to the `rejects` topic and `rejects` table
   with the exact reason. Messages that are not JSON go to the `dlq` topic.
2. **Clock skewed?** The tablet sends its own clock (`device_clock`) with each batch. If it differs
   from the server's `received_at` by more than 5 minutes, the record is **kept** with
   `clock_skew_flag = true` and `skew_seconds`. A wrong clock is not wrong data.
3. **Already stored?** `INSERT ... ON CONFLICT DO NOTHING`. A re-sent record (same `record_id`)
   is skipped. A new `record_id` for the same child, vaccine and dose is sent to rejects as
   `duplicate_dose`.
4. The whole batch is written in **one transaction**, retried on serialization conflicts (40001)
   or if a database node dies (the connection string lists all three nodes).
5. The Kafka offset is committed **only after** the database commit. A crash replays the batch,
   and step 3 makes the replay harmless.

## Database and stream: partition keys and consistency settings

| Layer | Partition / shard key | Why this key | Replication and consistency |
| --- | --- | --- | --- |
| Redpanda topic `vaccinations` | 6 partitions, message key = `record_id` | Random UUIDs spread records evenly over partitions; a re-sent record lands in the same partition | 3 brokers, replication factor 3 (Raft). The producer uses `acks=all` (majority of replicas) and idempotence. **The API answers 200 only after this confirmation: the acknowledgement point.** |
| Redpanda topic `sensor-readings` | 3 partitions, key = `sensor_id` | All readings of one fridge stay in order on one partition (needed for 1-minute windows and alerts) | RF 3, `acks=all` |
| CockroachDB `vaccination_records` | Primary key `record_id` (UUID v4). CockroachDB splits a table into ranges by primary key | Random keys spread inserts over all ranges and nodes, so the 20% "hot district" does not create a hot range. `district_id` is deliberately **not** the leading key | 3 nodes, one per zone (`--locality=zone=zone-a/b/c`), replication factor 3, Raft: a write commits on 2 of 3 replicas |
| Secondary indexes | `(district_id, device_ts)` for district queries; `received_at` **hash-sharded** (`USING HASH`) | Time-ordered inserts would all hit the last range; hash-sharding spreads them | Same as the table |
| Logical duplicates | `UNIQUE (child_id, vaccine_code, dose_no)` | A child cannot get the same dose twice; enforced by the database, not only by code | |

**Consistency settings, stated:**
- **Isolation: SERIALIZABLE** (CockroachDB default, not lowered). Each processor batch is one
  transaction; on a serialization conflict (SQLSTATE 40001) it is retried with jittered backoff.
- **Idempotent writes:** `INSERT ... ON CONFLICT (record_id) DO NOTHING`, so a re-delivered
  message changes nothing ("effectively once" = at-least-once delivery + idempotent writes).
- **Offsets are committed only after the database commit**, so a crash re-processes rather than loses.
- **Reads:** the read API reads committed data from the leaseholder (strongly consistent).
  The aggregator reads `AS OF SYSTEM TIME '-1s'` (bounded staleness of 1 s) so its full recount
  never blocks writers; dashboards are at most about 15 s + 1 s behind.
- **CAP choice:** CP. If a node is cut off from the other two it cannot reach a majority and stops
  accepting writes, so two versions of the truth cannot exist (no split-brain). The edge (tablets
  with an offline outbox, MQTT with Last Will, SMS store-and-forward) keeps working meanwhile.
- **Cache:** Valkey holds only derived totals (TTL 45 s, refreshed every 15 s); losing it loses nothing.

## Departures from the Milestone 1 design (and why)

| Milestone 1 design | In this prototype | Reason |
| --- | --- | --- |
| Three fault domains (racks / power / switches) at the NITA-U data centre | Docker Compose services labelled `zone-a`, `zone-b`, `zone-c` on one laptop | Annex A: one machine. The labels keep one database node and one broker per "zone"; a whole-zone failure is simulated by stopping that zone's containers |
| Raxio Namanve disaster-recovery site; Silo object storage with backups replicated there | Not built | Annex A: full site or region outage is covered in the design only |
| Load-balancer pair (floating IP) | One Nginx | One machine; Nginx shows the same behaviour that matters here (failover between API copies, per-device rate limit, 429 + Retry-After) |
| Three ingestion APIs (one per fault domain) | Two (`ingest-api-1`, `-2`) | Memory on the 8 GB laptop; two copies are enough to show failover (fault F6) |
| Three independent EMQX nodes | One Mosquitto broker | Lighter equivalent (Annex A); same MQTT behaviour used by the design: QoS 1, Last Will, shared subscriptions |
| Redpanda Connect as the MQTT → Redpanda bridge | Small Python bridge (`sensor_bridge`), two copies | Same rule (acknowledge to MQTT only after Redpanda confirms) but unit-tested, including against a real Mosquitto |
| Redis primary + replica + Sentinel | One Valkey cache | Redis 8 is AGPL-3.0; Valkey is BSD-3-Clause and protocol-compatible. One copy is enough because the cache only holds derived totals that the aggregator rebuilds within 15 s |
| TLS on every connection; CockroachDB in secure mode | Plain connections inside the private Docker network; CockroachDB `--insecure` | Not yet done in the prototype (Annex B: TLS where feasible). Synthetic data only; no port except the demo ports is exposed |
| Government single sign-on for dashboard users | `X-User` header looked up in the `users` table | Prototype stand-in; roles, the 403 rule and the audit log work exactly as designed |
| Inbound SMS adapter (basic phones send records by SMS) | Not built; SMS is outbound only (fridge alerts, dose reminders) through a mock gateway | Time; the tablet path covers the required ingestion. The mock gateway follows Annex B (no real SMS) |
| Edits of existing records (version check, last-writer-wins on HLC, `record_history`) | Tables exist (`version`, `updated_hlc`, `record_history`); the edit path is not built yet | Planned for experiment E6 (concurrent edits) |
| Full national scale | k = 20: 112 tablets, 160 facilities and sensors, 30.6 records/s baseline | Annex A3; the laptop has 8 GB instead of the 16 GB standard |
| CockroachDB default settings | `--cache=64MiB --max-sql-memory=96MiB`, internal timeseries storage turned off | Memory caps on the laptop; the internal timeseries kept each node near 100% CPU, and Prometheus already collects the same metrics |

## Try it (Windows PowerShell or Command Prompt, from the repo folder)

```
copy .env.example .env
docker compose up -d --build
docker compose ps
python scripts/send_test_batch.py
```

Expected: two lines starting with `200 {'status': 'acknowledged', ...}`. The second is the
same batch sent again, as a tablet retry would.

**See the records in Redpanda:** start the optional Console with `docker compose --profile tools up -d console`,
open http://localhost:8088 and choose Topics → vaccinations, or run

```
docker exec -it redpanda-0 rpk topic consume vaccinations -n 5
```

**Check the API copies are both working:** `docker compose logs ingest-api-1 ingest-api-2`
shows which instance acknowledged each batch.

**Fault F6 (restart an API during uploads):**

```
docker stop ingest-api-1
python scripts/send_test_batch.py
docker start ingest-api-1
```

Uploads still get 200, because Nginx sends them to `ingest-api-2`.

**Check the database (step 2):**

```
docker compose logs processor-1 processor-2
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT count(*) FROM vaccination_records;"
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT reason, detail FROM rejects;"
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT child_id, clock_skew_flag, skew_seconds FROM vaccination_records WHERE clock_skew_flag;"
```

Each run of `send_test_batch.py` sends its batch twice, so the record count should grow by
the batch size only once. Try `--skew-minutes 120` (records kept and flagged) and `--bad`
(three records rejected: dose 7, vaccinated before birth, duplicate dose).

**CockroachDB licence:** version 24.3+ throttles a multi-node cluster 7 days after it is first
started unless a licence key is set. Request the free Enterprise Free licence (students qualify)
and put it in `.env` as `COCKROACH_LICENSE=...`. `docker compose down -v` starts a new cluster.

### How the read path behaves (step 3)

1. **Aggregator.** Every 15 s, the copy holding the lease in `aggregator_lease` counts doses
   per district, vaccine, dose and ISO week (Uganda time; the measured clock skew is removed
   from flagged records first) and UPSERTs the counts into `district_coverage` in one
   transaction. It then writes one JSON answer per district plus a national summary into the
   cache, each expiring after 45 s. If the lease holder dies, the other copy takes over
   within 30 s. A full recount is used because it can never drift; at national scale it
   would be replaced by an incremental update from a CockroachDB changefeed.
2. **Read API.** The caller is identified by the `X-User` header (a prototype stand-in for
   government single sign-on). `officer_d001` (district officer) may read only D001;
   `analyst_national` may read every district and the national summary.
3. **Audit first.** Every request by a known user, including refused ones, is written to
   `audit_log` *before* data is returned. If the audit row cannot be written, the API returns
   503 and no data.
4. **Cache first.** Answers come from the cache (`"source": "cache"`). On a miss, or if the
   cache is down, the API reads `district_coverage` (`"source": "database"`) and refills
   the cache. The national summary holds totals only, never child-level data.

**Try the read path:**

```
python scripts/check_read_path.py
curl -H "X-User: officer_d001" http://localhost:8080/v1/coverage/districts/D001
curl -H "X-User: analyst_national" "http://localhost:8080/v1/coverage/national?week=2026-W47"
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT u.username, a.action, a.resource, a.at FROM audit_log a JOIN users u USING (user_id) ORDER BY a.at DESC LIMIT 10;"
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT * FROM aggregator_lease;"
```

(In PowerShell, use `curl.exe` instead of `curl`.)

**Dashboard:** open http://localhost:3000. Panels: services up, live database nodes,
unavailable ranges, newest record in the dashboard, batches and records per second,
acknowledgement time (p95), backlog, rejects and DLQ, transaction retries, read requests,
cache hit ratio, aggregator lease holder, and national doses by vaccine.
Prometheus itself is at http://localhost:9090 (Status → Targets shows every service).

### How the sensor path behaves (step 4)

1. **Sensors -> MQTT.** Each of the 160 simulated fridges (3,200 facilities / k 20) has its own
   MQTT connection and publishes one reading a minute (about 120 bytes) with **QoS 1** to
   `nidh/sensors/<id>/reading`. Each registers a **Last Will**: if its connection drops without
   a goodbye (power cut, dead battery), the broker itself publishes "offline" for it.
2. **Bridge -> Redpanda.** Both bridge copies share one subscription (`$share/bridge/...`), so the
   broker gives each message to one of them, or to the other if one is down. A message is
   **acknowledged to the broker only after Redpanda confirms it** (acks=all). If Redpanda is
   down, nothing is acknowledged; the bridge reconnects and the broker, which kept the session,
   sends the messages again. Mosquitto holds up to 20,000 messages per session meanwhile.
   A repeated reading (same `sensor_id` + `ts`) is forwarded once. Sensors bypass the
   ingestion API, and they use their own topic, so a sensor flood cannot slow vaccination uploads.
3. **Aggregator.** Readings are keyed by `sensor_id`, so each sensor belongs to one of the two
   copies. For every message it:
   - checks it (known facility, a temperature a probe can report, valid timestamps); bad -> `dlq`;
   - applies the alert rules: above 8 C -> `too_warm`, below 2 C -> `too_cold`, back inside ->
     `back_in_range`, Last Will -> `offline`, a reading from an offline sensor -> `back_online`.
     One alert per change, not one per reading;
   - builds **1-minute windows** (min, avg, max, count, out of range) in `sensor_readings_1min`
     (kept 90 days by row-level TTL). A window closes when the sensor's partition has moved
     past its minute, so replaying a backlog gives the same windows;
   - saves sensor state, alerts and finished windows in **one transaction**, then commits the
     offset of the oldest message still in an open window, so a crash rebuilds it exactly.
     Alert IDs are fixed by sensor + kind + moment, so a replay never raises an alert twice.
4. **Watcher** (only the copy holding the `sensor_watch` lease), every 15 s:
   - **silence check**: a sensor with no reading for 5 minutes (by server time, so a wrong
     sensor clock cannot hide it) -> `offline`;
   - **outbox**: alerts not yet published go to the `alerts` topic (for SMS, next step) and are
     then marked published. A crash in between can only send an alert twice, never lose it.
5. **Read API.** `GET /v1/alerts` shows alerts for the officer's own district (analysts: all, or
   `?district=D001`), audited like every other read, never cached.

**Try the sensor path:**

```
python scripts/check_cold_chain.py
python scripts/fridge_fault.py S0001 warm
python scripts/fridge_fault.py S0001 normal
curl.exe -H "X-User: officer_d001" http://localhost:8080/v1/alerts
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT sensor_id, kind, detail, at, published FROM alerts ORDER BY created_at DESC LIMIT 10;"
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT * FROM sensor_readings_1min WHERE sensor_id = 'S0001' ORDER BY window_start DESC LIMIT 5;"
docker exec -it redpanda-0 rpk topic consume alerts -n 3
```

`check_cold_chain.py` takes about 5 minutes (readings come once a minute); add `--silence` to
also test the 5-minute silence check (about 6 minutes more).

### How the SMS path behaves (step 5)

1. **Who gets what.** Fridge alerts go to the facility's work phone. Dose reminders go to the
   caregiver, **only if they consented** (`sms_consent`, sent by the tablet). The caregiver's
   phone is stored **encrypted** (`PHONE_KEY`); only the SMS sender can read it, just
   before sending. All numbers are synthetic (`SYN-07...`); the gateway refuses anything else.
2. **One message, never two.** Each SMS has a fixed ID: from the alert, or from child + vaccine
   + dose. So a repeated alert from the outbox, a tablet retry, or a second run of the reminder
   job cannot queue a second SMS; and the gateway skips a repeat of an ID it has delivered.
   A crash just after the gateway accepted a message therefore cannot cause a second SMS or a
   second charge.
3. **Reminder job** (every 60 s in the prototype, once a day in production): a reminder is
   due from 3 days before until 2 weeks after the next dose (multi-dose series 4 weeks apart,
   measles-rubella dose 2 at 18 months; simplified from the national schedule, all settings).
   **Monthly cap:** 180,000 reminders nationally, 9,000 at k = 20 (`SMS_MONTHLY_CAP`).
   Over the cap, a reminder is recorded as `capped` and never sent. **Fridge alerts are never
   capped.**
4. **Retries.** How long to keep trying depends on how long the message stays useful:
   fridge alerts every 20-40 s for **2 hours** (then `failed`: the alert is still on the
   dashboard and in `GET /v1/alerts`); reminders after 1, 2, 4 ... minutes, at most hourly,
   with random jitter, for **48 hours** (then `expired`). Before each try a reminder is
   `cancelled` if the child has had the dose in the meantime.
5. **Two copies.** Both read the `alerts` topic as one consumer group; only the holder of the
   `sms_sender` lease runs the reminder job and sends.

**Try the SMS path:**

```
python scripts/check_sms.py
curl.exe http://localhost:8092/sent?limit=5
curl.exe "http://localhost:8092/outage?seconds=120"
docker exec -it roach-0 ./cockroach sql --insecure -d nidh -e "SELECT kind, status, count(*), sum(attempts), sum(cost_ugx) FROM sms_messages GROUP BY 1, 2;"
```

### Load generator and reconciliation (step 6)

**Scale divisor k = 20** (Annex A3 allows 20, 10, 5, 2, 1; default 10). The test laptop has
8 GB RAM and Docker is capped at 4.8 GB, against the 16 GB standard machine, so k = 20 halves
the default load. Every rate below is the national figure / 20.

| Profile | Command | Load at k = 20 |
| --- | --- | --- |
| E1 baseline (run 3 times) | `docker compose run --rm generator e1 --run-id e1-run1` | 30.6 records/s for 10 min (about 18,330 records) |
| E2 campaign burst | `docker compose run --rm generator e2 --run-id e2` | ramp 5 min, plateau 15 min at 40.8/s, decay 10 min (about 55,000) |
| E2 + step-stress | `docker compose run --rm generator e2-step --run-id e2-step` | then 2x (81.5/s) and 3x (122/s) the plateau, 5 min each |
| E4 / E5 / supervised session | `docker compose run --rm generator steady --minutes 15 --run-id e4-f1` | steady 30.6/s for as long as needed |
| E6 duplicates | `docker compose run --rm generator e6 --run-id e6` | E1 load, 3% of batches re-sent once, one 500-record batch replayed 3 times |

The generator plays 2,240 / 20 = 112 tablets for 160 facilities. Sensors (160 at one reading a
minute = 2.7 readings/s = 53 / 20) come from `sensor-sim`, which is always running.
Realistic behaviour, all settings: 20% of tablets are in district D001 (Annex A3 hot partition),
about 10% of tablets are offline at any moment for 2-10 minutes, 5% have a clock 10 min-3 h
wrong; tablets sync every 15-45 s in batches of up to 500, keep records until a 200, honour
429 Retry-After, and back off 1, 2, 4 ... 60 s with jitter on errors. Records follow Annex B:
`SYN-` children from a pool of 1,000,000, vaccines BCG / OPV / PENTA / PCV / ROTA / IPV / MCV,
doses 1-3, about 1 KB each. Each record uses a new child + vaccine + dose combination, counted
in `results/generator_state.json`, so the generator never creates a logical duplicate by
accident. **Do not delete that file** unless you also wipe the database (`docker compose down -v`).

Output in `results/<run_id>/`: `sent.log`, `ack.log` (Annex C), `timeline.csv` (per second:
target, created, sent, acknowledged, 429, errors) and `summary.json` (latency p50/p95/p99,
throughput, HTTP status counts).

**Reconcile after every run and every fault:**

```
docker compose run --rm reconcile e1-run1
```

It waits until the processors' queue lag is 0 (from Prometheus), then writes
`results/<run_id>/reconcile.md` and `.json`: **Lost** (acknowledged, not stored), **Phantom**
(stored during the run window, never sent), **duplicate record_id rows** and **duplicate
child + vaccine + dose** must all be 0. Do not run other test scripts during a generator run,
or their records count as phantoms.

`sent.log` and `ack.log` are not committed (they are large); zip the `results` folder for the
Annex C evidence.

**Lease failover:** `docker stop aggregator-1` (if it holds the lease), wait 30 s, and
`aggregator-2` logs "took the lease". Start it again with `docker start aggregator-1`.

## Milestone 4: experiments (E1-E6, D1, fault menu, supervised session)

One script runs every experiment and saves all the evidence in `results/<run-id>/`:
`experiment.json` (timings, fault start/end, detection and recovery times, reconcile result,
resource peaks), `metrics.csv` (health signals from Prometheus every 2 s), `resources.csv`
(`docker stats` every 10 s), the generator's `summary.json`, `timeline.csv`, `sent.log`, `ack.log`,
and `reconcile.md` (Annex C: lost / phantom / duplicates). It uses only the Python standard
library, so it runs with the Python already on the laptop.

### Once, before the first experiment

```
docker pull nicolaka/netshoot:v0.13          # network tools for F4 / F5 (about 200 MB)
docker compose up -d --build                 # new processor (edits), read API (facility endpoint)
docker compose up -d --force-recreate db-init   # adds record_history.edit_id + 150 officers, 100 analysts
docker compose logs db-init --tail 5         # should end without errors
```

### Run order (about 3 hours in total)

| # | Command | Time | What it shows |
| --- | --- | --- | --- |
| 1 | `python scripts/experiment.py e1 --run-id e1-run1` (then `e1-run2`, `e1-run3`) | 3 x 11 min | E1 baseline, 30.55 rec/s; run 3 times for spread |
| 2 | `python scripts/experiment.py e2 --run-id e2` | ~40 min | E2 campaign burst, then step-stress 2x and 3x |
| 3 | `python scripts/experiment.py e3 --run-id e3-before` | 11 min | E3 200 dashboard users (70% summary, 30% facility) with E1 load |
| 4 | `python scripts/experiment.py optimise` then `... e3 --run-id e3-after` | 12 min | facility index: plan before/after, E3 again |
| 5 | `python scripts/experiment.py e4 F1 --run-id e4-f1` | 13 min | database node hard-stop |
| 6 | `python scripts/experiment.py e4 F3 --run-id e4-f3` | 13 min | processor killed mid-batch |
| 7 | `python scripts/experiment.py e4 F4 --run-id e4-f4` | 13 min | 500 ms delay + 5% loss to the database |
| 8 | `python scripts/experiment.py e5 db --run-id e5-db` | ~11 min | rolling restart of the 3 database nodes under E1 load |
| 9 | `python scripts/experiment.py e6 --run-id e6` | ~11 min | 3% re-sends, 500-record batch x3, 100 children with 2 concurrent edits |
| 10 | `python scripts/experiment.py d1 --repeat 20` | ~15 min | Annex C D1: kill the broker that leads the record's partition right after the 200 |

At least three faults are needed and one must be F1 or F5; F2, F5 and F6 work the same way
(`e4 F2`, `e4 F5`, `e4 F6`). For the **supervised session** practise
`python scripts/experiment.py session F1` (3 min baseline, fault, 3 min recovery); on the day the
fault is drawn by lot, so practise each one once. Each run ends by printing the acknowledged count,
latency, reconcile PASS/FAIL and, for faults, detection and recovery times.

### How detection and recovery are measured

- **Detection** = seconds from the fault to the first 2-second sample in which monitoring shows it
  (F1/F5: live nodes < 3 or under-replicated ranges; F2: brokers up < 3 or under-replicated
  partitions; F3: processors up < 2; F4: queue lag or batch p95 rises well above the baseline;
  F6: an API down or errors). Prometheus scrapes every 5 s, so the resolution is about 5 s.
- **Recovery** = seconds from the end of the fault until every health signal is normal for three
  samples in a row (all nodes up, no under-replicated ranges, queue lag back near baseline).
- **Correctness** is not taken from the dashboards: `reconcile` compares `ack.log` with the
  database after every run (Lost = Phantom = duplicates = 0).

### Conflict policy for concurrent edits (E6)

An edit carries `expected_version`, a hybrid-logical-clock value `hlc`, the `facility_id` and an
`edit_id`. If `expected_version` equals the stored version the edit is applied. Otherwise **last
writer wins on (hlc, facility_id)**: the larger hlc wins and the larger facility_id breaks a tie,
so every node reaches the same answer. Every edit, winner or loser, is written to `record_history`
with outcome `applied` or `lost_conflict`, so nothing is silently dropped; a re-sent edit (same
`edit_id`) is skipped. `generator/app/e6_conflicts.py` checks the final state of every record
against this rule and writes `results/e6/e6_conflicts.md`.

### Optimisation

The facility query (`GET /v1/coverage/facilities/{id}`) filters on `facility_id` and `device_ts`.
There was no index on those columns, so CockroachDB scanned the whole table (`FULL SCAN` in
`results/optimise/explain_before.txt`). `db/optimise.sql` adds
`idx_facility_time (facility_id, device_ts) STORING (vaccine_code, dose_no)`; the effect is measured
by comparing facility-query p95 in `results/e3-before/` and `results/e3-after/`.

## Running the tests (no Docker needed)

```
cd ingest_api
pip install -r requirements-dev.txt
pytest -q
cd ../processor
pip install -r requirements-dev.txt
pytest -q
cd ../aggregator
pip install -r requirements-dev.txt
pytest -q
cd ../read_api
pip install -r requirements-dev.txt
pytest -q
cd ../sensor_bridge
pip install -r requirements-dev.txt
pytest -q
cd ../sensor_aggregator
pip install -r requirements-dev.txt
pytest -q
cd ../sms_sender
pip install -r requirements-dev.txt
pytest -q
cd ../generator
pip install -r requirements-dev.txt
pytest -q
```

Extra live tests run automatically where the tools are installed: `sensor_bridge` starts a real
Mosquitto (if `mosquitto` is on the PATH) to test the Last Will, shared subscription and
redelivery when Redpanda cannot confirm; `sensor_aggregator` runs its real SQL against
PostgreSQL if `NIDH_PG_DSN` is set (e.g. `postgresql://postgres@localhost:5432/nidh`);
`sms_sender` does the same and also starts the mock gateway, to test outage, retry, expiry,
cancellation, the cap and "never twice".

The tests replace Redpanda with a fake producer and check: acknowledgement only after the
stream confirms, 503 when it cannot, record_id and batch-size checks, the 429 rate limit,
and that records with bad content are forwarded rather than dropped.

## Memory budget so far

Docker on the test laptop has 4.8 GB, so every container has a memory cap. Total caps:
3 x 448 MB Redpanda (320 MB each for Redpanda itself), 3 x 512 MB CockroachDB (64 MiB cache,
96 MiB SQL memory), 2 x 160 MB API, 2 x 160 MB processor, 64 MB Nginx: about 3.6 GB.
Step 3 adds 48 MB cache, 2 x 96 MB aggregator, 2 x 128 MB read API, 192 MB Prometheus and
160 MB Grafana: about 4.4 GB of caps in all. Step 4 adds 32 MB Mosquitto, 2 x 64 MB bridge,
2 x 96 MB sensor aggregator and 96 MB simulator: 4,880 MiB of caps, just under the 4.8 GB.
Step 5 lowers the ingestion API and processor caps from 160 to 96 MB (they used 28-45 MB) and
adds 32 MB gateway and 2 x 64 MB SMS sender: 4,784 MiB of caps. Real use: about 2.0 GB
measured after step 4.
The first version (about 5 GB of caps) froze the laptop, so the caps were lowered and the
Console made optional.
Check real use with `docker stats --no-stream`.

**After changing a config file** (`infra/nginx/nginx.conf`, `infra/prometheus/prometheus.yml`),
run `docker compose restart nginx prometheus`. These files are mounted into running containers,
and `docker compose up` does not restart a container just because a mounted file changed.
Check Prometheus at http://localhost:9090/targets: every target should be UP.

**Database CPU:** by default CockroachDB stores its own internal metrics in its own tables.
On the test laptop this kept every node at 100-136% CPU with no traffic. `db-init` turns it
off (`timeseries.storage.enabled = false`), which brought idle CPU down to 8-11% per node.
Prometheus still collects the same metrics, but CockroachDB's own admin page graphs are empty.

## Repository layout (target)

```
ingest_api/        FastAPI batch endpoint            (built)
processor/         validate, skew flag, dedup, insert (built)
db/                schema.sql + seed.sql (built)
aggregator/        district_coverage + cache, with lease (built)
read_api/          roles, audit log, cache first (built)
sensor_bridge/     MQTT -> Redpanda, ack after confirm (built)
sensor_aggregator/ windows, alerts, silence check, outbox (built)
sensor_sim/        160 synthetic fridges + fault control (built)
sms_gateway/       mock SMS provider (built)
sms_sender/        alert SMS, reminders, cap, retries (built)
generator/         load generator + reconcile (built)
infra/             nginx, prometheus, grafana, mosquitto (built)
loadtest/  faults/  reconcile/  results/  docs/
```
