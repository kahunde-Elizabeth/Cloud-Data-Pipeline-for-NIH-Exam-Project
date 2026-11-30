# Third-party components

Every outside image, library and tool used by the prototype, with its version, source and
licence. Licences were checked on 30 November 2026: Python libraries from each package's own
metadata (`License-Expression`), container images from the licence file in each project's
source repository. None of these components was modified; each runs unchanged as a separate
process or is imported as a library.

## Container images

| Component | Version | Source | Licence | Notes |
| --- | --- | --- | --- | --- |
| Redpanda | v24.3.1 | https://hub.docker.com/r/redpandadata/redpanda | Business Source License 1.1 (https://github.com/redpanda-data/redpanda/blob/dev/licenses/bsl.md) | Use is allowed except offering Redpanda itself as a commercial streaming or queuing service, which this project does not do |
| Redpanda Console | v2.8.0 | https://hub.docker.com/r/redpandadata/console | Business Source License 1.1 for the core; enterprise features under the Redpanda Community License (https://github.com/redpanda-data/console/blob/master/licenses/README.md) | Optional tool (`profiles: [tools]`); only free core features are used |
| CockroachDB | v24.3.0 | https://hub.docker.com/r/cockroachdb/cockroach | CockroachDB Software License (https://github.com/cockroachdb/cockroach/blob/master/LICENSE) | Needs a licence key after a 7-day grace period; students qualify for the free Enterprise Free licence (https://www.cockroachlabs.com/docs/stable/licensing-faqs). The key goes in `.env` as `COCKROACH_LICENSE` and is never committed |
| Nginx | 1.27-alpine | https://hub.docker.com/_/nginx | BSD-2-Clause (https://github.com/nginx/nginx/blob/master/LICENSE) | |
| Valkey (cache) | 8.0-alpine | https://hub.docker.com/r/valkey/valkey | BSD-3-Clause (https://github.com/valkey-io/valkey/blob/unstable/COPYING) | Chosen instead of Redis 8, which is AGPL-3.0 |
| Prometheus | v3.0.1 | https://hub.docker.com/r/prom/prometheus | Apache-2.0 (https://github.com/prometheus/prometheus/blob/main/LICENSE) | |
| Grafana OSS | 11.3.0 | https://hub.docker.com/r/grafana/grafana-oss | AGPL-3.0 (https://github.com/grafana/grafana/blob/main/LICENSE) | Used unmodified as a separate service; only configuration and a dashboard file are supplied |
| Eclipse Mosquitto | 2.0.20 | https://hub.docker.com/_/eclipse-mosquitto | EPL-2.0 OR BSD-3-Clause (EDL-1.0) (https://github.com/eclipse-mosquitto/mosquitto/blob/master/LICENSE.txt) | |
| Python base image | 3.12-slim | https://hub.docker.com/_/python | Python Software Foundation License; Debian packages in the image under their own licences | Base for every service built from this repository |

## Python libraries

| Library | Version | Used by | Licence |
| --- | --- | --- | --- |
| FastAPI | 0.165.0 | ingest_api, read_api | MIT |
| Uvicorn | 0.54.0 | ingest_api, read_api | BSD-3-Clause |
| Pydantic | 2.13.5 | ingest_api | MIT |
| aiokafka | 0.15.0 | ingest_api, processor, sensor_bridge, sensor_aggregator, sms_sender | Apache-2.0 |
| prometheus_client | 0.26.0 | all services | Apache-2.0 AND BSD-2-Clause |
| psycopg (binary) | 3.3.9 | processor, aggregator, read_api, sensor_aggregator, sms_sender, generator | LGPL-3.0-only (used as an unmodified library) |
| psycopg-pool | 3.3.3 | read_api | LGPL-3.0-only (used as an unmodified library) |
| redis (redis-py client) | 8.1.0 | aggregator, read_api | MIT |
| paho-mqtt | 2.1.0 | sensor_bridge, sensor_sim | EPL-2.0 OR BSD-3-Clause |
| httpx | 0.28.1 | sms_sender, generator; tests | BSD-3-Clause |
| cryptography | 50.0.1 | processor, sms_sender | Apache-2.0 OR BSD-3-Clause |
| pytest (tests only) | 9.1.1 | all test suites | MIT |

## Tools

| Tool | Use | Licence |
| --- | --- | --- |
| Docker Desktop | runs the prototype on Windows 11 (WSL 2) | Docker Subscription Service Agreement: free for personal use, education and small businesses |
| Docker Compose | `docker compose up -d` | Apache-2.0 |
| draw.io (diagrams.net) | Milestone 1 diagrams | Apache-2.0 |

## AI assistance

AI assistance is not a third-party software component; it is declared separately in
[AI_USE.md](AI_USE.md).
