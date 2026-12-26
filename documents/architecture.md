# Architecture

OpsPilot is a set of four services connected by Kafka, with ClickHouse as the telemetry store and PostgreSQL as the incident store. The system runs locally via Docker Compose (NFR-15) and is designed to scale out per service.

Functional requirements are numbered 1–10 and NFRs are NFR-01…NFR-15, both as defined in [README.md](../README.md). Wire formats are in [event-schema.md](event-schema.md) and [api-contracts.md](api-contracts.md).

---

## 1. Context

```mermaid
flowchart LR
  APPS[Instrumented apps] -->|HTTP telemetry| COL[opspilot-collector]
  COL --> K1[(Kafka: telemetry)]
  K1 --> AE[opspilot-alert-engine]
  K1 --> CH[(ClickHouse)]
  AE --> K2[(Kafka: alerts)]
  K2 --> IA[opspilot-incident-api]
  IA --> PG[(PostgreSQL)]
  IA --> INV[opspilot-investigation-agent]
  INV -->|bounded tools| CH
  INV -->|deploy history| DEP[(Deploy source)]
  INV -->|result| IA
  ENG[Engineer / UI / CLI] -->|OAuth2| IA
```

---

## 2. Components

| Component | Responsibility | Stack | Port | State |
|-----------|----------------|-------|------|-------|
| `opspilot-collector` | Receive, validate, publish telemetry; write DLQ | Go | 8080 | stateless |
| `opspilot-clickhouse-writer` | Consume telemetry, batch-insert into ClickHouse, DLQ failed inserts | Go | 8084 (health only) | stateless; offsets in Kafka |
| `opspilot-alert-engine` | Consume telemetry, evaluate rules, dedupe by fingerprint, emit alert transitions (never opens incidents) | Go | 8081 | window state in memory, rebuilt from Kafka on restart |
| `opspilot-incident-api` | Incidents, alert rules, teams, on-call, audit, OAuth2, investigations API | Spring Boot | 8082 | PostgreSQL |
| `opspilot-investigation-agent` | Run bounded investigations; serve investigation tools as an MCP server; store evidence-backed results | Python | 8083 | stateless; run state in incident API |
| Kafka | Durable queue between stages | Apache Kafka (KRaft) | 9092 | topics per [event-schema §4](event-schema.md#4-kafka-messages) |
| ClickHouse | Logs and metrics storage and query | ClickHouse | 8123 | `logs`, `metrics` tables |
| PostgreSQL | Incidents, rules, teams, users, audit | PostgreSQL 16 | 5432 | schema per service |
| Keycloak (or any OIDC IdP) | Token issuance for humans and services | Keycloak | 8180 | local dev only in compose |

---

## 3. Data flow

### 3.1 Ingest (requirements 1, 2)

1. App posts a batch to `POST /v1/telemetry/batch`.
2. Collector validates each event against the envelope (event-schema §1). Invalid events are returned in `results` and never published.
3. Valid events are produced to `opspilot.telemetry.v1`, keyed by `service/environment`. The collector returns `202` only after Kafka acks (NFR-04).
4. ClickHouse writer consumes the same topic and inserts in batches (≤ 10k rows or 1 s).
5. Events that fail processing go to `opspilot.telemetry.dlq.v1` with an error object (event-schema §6).

### 3.2 Alerting (requirements 3, 4)

1. Alert engine consumes `opspilot.telemetry.v1` in per-partition order.
2. For each rule, it maintains a sliding window per fingerprint (rule, service, environment, labels).
3. On a state change (not-firing → firing, firing → resolved), it emits an alert event to `opspilot.alerts.v1`.
4. Ongoing conditions do not re-emit (no alert spam).
5. Rules are loaded from the incident API and reloaded on `opspilot.rules.v1` changes plus a 60 s poll.

### 3.3 Incidents (requirements 5, 6)

1. Incident API consumes `opspilot.alerts.v1`.
2. A firing alert with a fingerprint that has no open incident opens one. Matching fingerprints attach to the existing incident. Only the incident API creates incidents; the alert engine never does (D9).
3. Consumption is idempotent on `alert_id`; replays do not create duplicate incidents (NFR-07).
4. Lifecycle: `OPEN → ACKNOWLEDGED → RESOLVED`, every action written to the audit timeline.

### 3.4 Investigation (requirements 7, 8, 9)

1. Engineer or auto-trigger calls `POST /v1/incidents/{id}/investigations`.
2. Incident API creates the investigation (`running`) and calls the agent.
3. Agent loads incident context, then calls only the bounded tools (search logs, query metrics, list deploys, get incident context). The tools are served by an MCP server hosted in the agent (D10). Budgets: 20 calls, 120 s.
4. Agent builds observations and root-cause hypotheses. Each hypothesis must cite refs from tool results (NFR-12). If evidence is missing, it reports `insufficient_evidence` (NFR-13).
5. Agent writes the result to the incident API; the incident API is the system of record. Humans review findings in the incident view (requirement 9).

---

## 4. Storage

### 4.1 ClickHouse

| Table | Engine | Order key | Partition | TTL |
|-------|--------|-----------|-----------|-----|
| `logs` | `ReplacingMergeTree` | `(service, environment, timestamp, event_id)` | `toYYYYMMDD(timestamp)` | 14 d (configurable) |
| `metrics` | `MergeTree` | `(service, environment, name, timestamp)` | `toYYYYMMDD(timestamp)` | 30 d (configurable) |

Deduplication: `logs` uses `ReplacingMergeTree`. Its deduplication key is the sort key, which includes `event_id`, so retried duplicates collapse during background merges (NFR-07). Queries that need exact counts use `FINAL` or `uniqExact(event_id)`.

Labels are stored as `Map(String, String)`.

### 4.2 PostgreSQL

One database, one schema per owning service. Only `opspilot-incident-api` writes to the `incidents` schema. Core tables: `incidents`, `incident_alerts`, `timeline_entries`, `alert_rules`, `investigations`, `teams`, `oncall_schedules`, `users`, `service_tokens`.

Unique constraint on `alerts.alert_id` and on open-incident `fingerprint` to enforce idempotency at the database level.

---

## 5. Reliability and scale

| Concern | Approach | NFR |
|---------|----------|-----|
| Durable ingest | Ack after Kafka produce; client retries with `event_id` dedup | NFR-04, NFR-07 |
| Backpressure | Bounded in-memory queue in collector; `429` + `Retry-After` when full | NFR-06 |
| Downstream outage | Kafka buffers; ClickHouse/API outages pause consumers, no loss | NFR-05 |
| Bad events | DLQ topic with error metadata, manual replay | NFR-04 |
| Horizontal scale | Collector and alert engine scale by partition / replica count; consumer groups per service | NFR-03 |
| Latency | Alert path target p95 ≤ 2 s from accept to alert engine | NFR-02 |
| Throughput | Target 50k events/s on one node under defined benchmark; benchmarked in P0 (project milestone 1) | NFR-01 |
| Observability | Prometheus metrics, JSON logs, health endpoints, OpenTelemetry traces on every service | NFR-09 |
| Security | OAuth2 (humans), client-credential service tokens, RBAC, input validation at every edge | NFR-08 |

Failure behaviour summary:

- Kafka down → collector returns `503`; clients retry.
- ClickHouse down → telemetry queues in Kafka; alerting unaffected; log search returns errors to the agent.
- Incident API down → alerts queue in `opspilot.alerts.v1`; no incident loss.
- Agent down → investigation stays `running` until timeout, then marked `failed`; manual retry allowed.

---

## 6. Security model

- Humans authenticate via OIDC; incident API validates JWTs and enforces RBAC (roles in api-contracts §3.0).
- Services authenticate with client-credential tokens scoped to their function (`telemetry:write`, `internal`).
- Investigation agent has no database credentials. It reads ClickHouse through a read-only user limited to the `logs` and `metrics` tables, and reaches the incident API only through internal endpoints.
- TLS between services in any non-local environment.
- Secrets come from environment variables or a secret store; none in the repo.

---

## 7. Deployment

### 7.1 Local (Docker Compose, NFR-15)

```
docker compose up   # kafka, clickhouse, postgres, keycloak, collector, alert-engine, incident-api, investigation-agent
```

Each service has its own `Dockerfile` and `README.md` with its config keys. Compose file lives at the repo root (to be added).

### 7.2 Startup order

Infra (Kafka, ClickHouse, PostgreSQL, Keycloak) → collector → alert engine → incident API → investigation agent. Services retry dependency connections with backoff and report `ready` only when connected.

---

### 7.3 Production target (Kubernetes)

Compose is the local path. Production runs on Kubernetes: one Deployment per service, consumer groups scaled by replica count, CI/CD that builds and deploys each service image, and OpenTelemetry traces and Prometheus metrics feeding dashboards and alerts (NFR-09). Kubernetes manifests or Helm charts land in P1, after the P0 pipeline works. The deploy source for `list_deploys` may be the Kubernetes API (see §9).

---

## 8. Decisions

| # | Decision | Reason | Status |
|---|----------|--------|--------|
| D1 | Kafka between ingest and processing | Durability, backpressure, replay (NFR-04, NFR-06) | accepted |
| D2 | ClickHouse for logs and metrics | Column store suited to high-volume time-range queries | accepted |
| D3 | PostgreSQL for incidents | Relational integrity, transactions, audit (NFR-11) | accepted |
| D4 | Spring Boot for incident API | Mandated by the requirements | accepted |
| D5 | Collector and alert engine language: Go | High-throughput, low-footprint services with simple concurrency for Kafka consumers and producers; keeps Spring Boot scoped to the incident API and Python to the agent | accepted |
| D6 | Investigation agent in Python | Best LLM tooling ecosystem | accepted |
| D7 | Investigation agent reads only through bounded tools | Prevents raw DB access and unsupported claims (NFR-08, NFR-12) | accepted |
| D8 | Keycloak for local OIDC | Standard, runs in compose | proposed |
| D9 | Alert engine dedupes and emits transitions; only the incident API opens incidents | Keeps incident creation in the system of record (D3, NFR-07); the engine only evaluates and dedupes | accepted |
| D10 | Investigation tools served through an MCP server hosted by the agent | Project plan requirement; one tool contract for any MCP client; bounded tools stay the only data path (D7) | accepted |
| D11 | Production on Kubernetes; Docker Compose for local development | Project plan platform goal (CI/CD, tracing, alerts); Compose stays for local runs (NFR-15) | accepted |

---

## 9. Open questions

- Auto-resolve policy default (per team vs global).
- Deploy history source for `list_deploys` (CI webhook vs Kubernetes API).
- Whether alert engine state is persisted (RocksDB/Kafka Streams state store) or rebuilt from the topic on restart.
