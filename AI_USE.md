# AI-use declaration

> **Draft: rewrite this in your own words before submitting.** Remove this line when done.

## Tool used

Claude (Anthropic), through the Claude app, in text and voice conversations between
18 and 30 November 2026.

## What the AI did

- **Explained concepts** I asked about: replication and majority (Raft), the CAP trade-off,
  idempotency, at-least-once delivery, retry storms and jitter, MQTT QoS and Last Will,
  serializable transactions, and how Docker Compose connects services.
- **Drafted the Milestone 1 diagrams** (draw.io) and the structure of the design pack, and
  checked the arithmetic in the capacity and availability estimates.
- **Researched and summarised sources** for Milestone 2 (licences of CockroachDB, EMQX, Redis,
  MinIO/Silo; hosting at NITA-U and Raxio; the Data Protection and Privacy Act 2019).
- **Wrote most of the prototype code** in this repository (the Python services, SQL schema,
  Docker Compose file, Nginx/Prometheus/Grafana configuration, test suites, generator and
  reconcile scripts) from my requirements, and the README text.
- **Asked me questions** after each step to check that I understood it.

## What I did

- **Made the design decisions**, including: NITA-U National Data Centre as the primary site with
  Raxio as disaster recovery; Silo instead of MinIO; independent (unclustered) EMQX nodes;
  CockroachDB as the operational database; the SMS reminder rule (one reminder per due dose,
  consenting caregivers only, 180,000 a month); 48 hours of retries for reminders and 2 hours
  for fridge alerts; scale divisor k = 20 for my 8 GB laptop.
- **Directed changes**, such as eight corrections to the data-flow diagram.
- **Ran every step on my own laptop** (Windows 11, Docker Desktop), read the output and
  reported the errors, and checked each fix: the Nginx 502 after the APIs restarted, Docker/WSL
  freezing when memory limits were too high, duplicated rejects on tablet retries, CockroachDB
  using 100% CPU, and Prometheus not reloading its configuration.
- **Ran and checked the tests and results** recorded in this repository (for example the
  trial run: 3,664 records sent and acknowledged, reconcile PASS with 0 lost, 0 phantom,
  0 duplicates).
- **Studied the system** step by step until I could explain it: what each part does, why the
  acknowledgement points are where they are, and what happens in each failure.

## Checking

I compared the AI's output against the exam paper and the cited documentation, and I did not
submit anything I could not explain. All data is synthetic (`SYN-` identifiers); no real
personal data was given to the AI.
