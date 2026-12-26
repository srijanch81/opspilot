# Roadmap: first month (P0 scope)

A four-week plan to reach the P0 MVP from the [README](../README.md#mvp-priorities): ingestion → Kafka → ClickHouse, threshold alerts, incident creation and basic lifecycle, and AI investigation with evidence-backed summaries.

Requirement numbers refer to the Functional requirements in [README.md](../README.md#functional-requirements). Designs live in [architecture.md](architecture.md), [event-schema.md](event-schema.md), and [api-contracts.md](api-contracts.md).

---

## Start here

1. Close decision **D5** in [architecture.md](architecture.md#8-decisions): collector and alert engine are written in **Go**. Stack overall: Go (collector, alert engine), Spring Boot (incident API), Python (investigation agent). Datastores: Kafka, ClickHouse, PostgreSQL.
2. Build the local infrastructure with Docker Compose (Kafka, ClickHouse, PostgreSQL, Keycloak).

Everything else depends on these two.

---

## Start order and stack per service

Code order follows the data path. All four services are scaffolded in week 1.

| Service | Start | Tech stack | Notes |
|---|---|---|---|
| `opspilot-collector` | Week 2 (first code) | Go, `net/http`, franz-go (Kafka producer and consumer), go-playground/validator (envelope), Prometheus client, Testcontainers for Go | `202` only after Kafka ack; `429` + `Retry-After` when bounded queue is full. ClickHouse writer is a separate repo (`opspilot-clickhouse-writer`). 50k events/s benchmark in Week 4 (project milestone 1). |
| `opspilot-alert-engine` | Week 3 | Go, franz-go consumer group, in-memory sliding window per fingerprint, Prometheus client, `/healthz` | Consumes in partition order (one goroutine per partition); emits `firing`/`resolved` on state change only. Window rebuilt from Kafka on restart. Dedupes by fingerprint; never opens incidents (D9). |
| `opspilot-incident-api` | Scaffold week 1, build week 3 | Spring Boot 3, Spring Data JPA, Flyway, PostgreSQL 16, Spring Security OAuth2 resource server (Keycloak), spring-kafka consumer on `opspilot.alerts.v1`, springdoc OpenAPI | Spring Boot mandated (D4). Idempotent on `alert_id`. Opens incidents from alerts (system of record). OAuth2/RBAC stubbed in week 3, enforced in week 4. |
| `opspilot-investigation-agent` | Week 4 | Python 3.12, FastAPI + uvicorn (run and health endpoints), Anthropic Python SDK, httpx for bounded tool calls, Pydantic v2 for the investigation schema, pytest | Reads only through bounded tools, never raw DB (D7). Tools served by an MCP server hosted in the agent (D10). 20-call and 120 s budgets via asyncio timeouts. Default model `claude-sonnet-5-6`, to be confirmed before starting. |

**Shared infra:** Kafka (KRaft), ClickHouse, PostgreSQL 16, Keycloak (D8, still proposed), all run via `docker-compose.yml`.

---

## Project milestones

The five milestones in the project plan, mapped onto this roadmap. Milestone 5 is only partly done in month one; its full form lands in month two.

| # | Project milestone | Lands in | Target |
|---|---|---|---|
| 1 | Collector sustains 50k events/s on one machine, with backpressure and batching | Week 2 baseline; Week 4 benchmark | End of month 1 |
| 2 | Alert rules on the stream; incidents created through the Spring Boot API | Week 3 | End of week 3 |
| 3 | Spring Boot service with OAuth2, RBAC, and incident lifecycle | Lifecycle week 3; OAuth2/RBAC week 4 | End of week 4 |
| 4 | Python agent with a tool loop (search logs, metrics, deploys, summary), tools over MCP | Week 4 | End of week 4 |
| 5 | Eval suite: 20 replayed incidents, scored automatically | 5 seed incidents in week 4 | Full 20 in month 2 (requirement 10) |

---

## Week 1: Foundation

**Goal:** the local environment runs, and the data model exists.

- [x] Close D5 in `architecture.md` (status: accepted: Go for collector and alert engine).
- [ ] `docker-compose.yml` at repo root: Kafka (KRaft), ClickHouse, PostgreSQL 16, Keycloak.
- [ ] ClickHouse DDL for `logs` and `metrics` (see [architecture.md §4.1](architecture.md#41-clickhouse)).
- [ ] Kafka topic creation script: `opspilot.telemetry.v1`, `opspilot.telemetry.dlq.v1`, `opspilot.alerts.v1`, `opspilot.rules.v1` (see [event-schema.md §4](event-schema.md#4-kafka-messages)).
- [ ] Scaffold each service: Dockerfile, health endpoints, README with run steps.

**Done when:** `docker compose up` brings every infra container up healthy, and topics and tables exist.

---

## Week 2: Ingest path (requirements 1, 2)

**Goal:** telemetry goes from HTTP into ClickHouse, and bad events are rejected with clear errors.

- [ ] Collector: `POST /v1/telemetry/batch`. Validate each event against the envelope ([event-schema.md §1](event-schema.md#1-telemetry-envelope)).
- [ ] Return `202` only after Kafka acknowledges (NFR-04). Return `429` with `Retry-After` when the bounded queue is full (NFR-06).
- [ ] Send failed events to the DLQ with an error object ([event-schema.md §6](event-schema.md#6-error-object)).
- [ ] ClickHouse writer: consumes `opspilot.telemetry.v1`, batch-inserts (≤10k rows or 1 s).
- [ ] Unit tests for validation. Integration tests (Testcontainers) for Kafka → ClickHouse.
- [ ] Rough load test to record a baseline. The 50k events/s target (NFR-01) is tracked as project milestone 1 and benchmarked in week 4.

**Done when:** a curl batch lands in ClickHouse, and invalid events come back in `results` with the correct error codes.

**Decided:** the ClickHouse writer is a separate service in its own repo, `opspilot-clickhouse-writer`, not a second process in the collector repo. Reason: independent deploy, scale, and failure domain.

---

## Week 3: Alerting and incidents (requirements 3–6)

**Goal:** a threshold breach produces one alert and one incident, and replays create nothing new.

- [ ] Alert engine: load rules, keep a sliding window per fingerprint, emit only on state change (`firing` / `resolved`) ([event-schema.md §5](event-schema.md#5-alert-event)).
- [ ] Alert engine consumes telemetry in partition order.
- [ ] Incident API (Spring Boot): PostgreSQL schema for incidents, alerts, timeline, and rules.
- [ ] Incident API: idempotent consumer on `alert_id`. Open a new incident, or attach by fingerprint to an open one (NFR-07).
- [ ] Incident API: acknowledge, resolve, notes, and timeline ([api-contracts.md §3.1](api-contracts.md#31-incidents)).
- [ ] Incident API: alert rule CRUD ([api-contracts.md §3.5](api-contracts.md#35-alert-rules)).
- [ ] OAuth2/RBAC stays stubbed this week. It is enforced in week 4.

**Done when:** a metric crosses a rule threshold → one alert → one incident. Replaying the same alert creates no duplicate.

---

## Week 4: AI investigation (requirements 7–9)

**Goal:** an incident gets an investigation whose every root cause cites real tool results.

- [ ] Agent (Python): tools `search_logs`, `query_metrics`, `list_deploys`, `get_incident_context` ([api-contracts.md §4.2](api-contracts.md#42-tools-bounded-read-only)), served through an MCP server hosted by the agent (D10).
- [ ] `list_deploys` may use a fixture or CI webhook. A fixture is enough for this month.
- [ ] Enforce budgets: 20 tool calls, 120 s wall time.
- [ ] Output matches the investigation schema ([api-contracts.md §3.4](api-contracts.md#34-investigations)). Drop any cause with no evidence (NFR-12). Return `insufficient_evidence` when warranted (NFR-13).
- [ ] Wire `POST /v1/incidents/{id}/investigations` and store the result.
- [ ] Start the evaluation set: 5 seed incidents with known causes. It grows to 20 in month 2 (project milestone 5, requirement 10).
- [ ] OAuth2 enforcement and RBAC on the incident API (required, project milestone 3).
- [ ] 50k events/s benchmark on one machine, with backpressure and batching in place. Record the result, or document the bottleneck and the plan (project milestone 1).

**Done when:** an incident produces an investigation, and every cause cites a real tool ref.

**Decision needed this week:** the model for the agent. Default: `claude-sonnet-5-6`, which is cheaper for tool-heavy loops. Confirm before starting.

---

## Not this month

- P1: retries and DLQ replay tooling, auto-resolve policy, audit history UI, full evaluation harness with 20 incidents (requirement 10, NFR-14), Kubernetes deployment with CI/CD and tracing.
- P2: tuning beyond 50k events/s, horizontal scaling, richer failure recovery, dashboards, MCP server for external clients.
- P3: auto-remediation, anomaly detection, multi-tenant isolation.

---

## Risks

| Risk | Mitigation |
|------|------------|
| The agent is the least certain part and can eat the week. | Timebox to 3 days. Cut `list_deploys` to a fixture first. |
| Nobody owns the ClickHouse writer. | Resolved: separate repo `opspilot-clickhouse-writer`, owned like the other services. |
| Three languages (Go, Spring Boot, Python) split the team's attention. | Keep Go to the two data-plane services, Spring Boot to the incident API only, and Python to the agent. Shared conventions: health endpoints, env config, Docker images. |
| Local resource use: Kafka, ClickHouse, Postgres, and Keycloak together are heavy. | Give Docker at least 8 GB RAM. Use profiles to start subsets. |
| Agent cost grows with tool-call loops. | Enforce the 20-call budget. Log tokens per investigation. |
| Month 1 now carries the 50k benchmark and OAuth2/RBAC as well as the pipeline. | Benchmark in week 2 for an early signal. If RBAC or the benchmark slips, record it as a known gap, not silently dropped. |

---

## Definition of done for the month

- `docker compose up` runs the whole pipeline locally.
- Telemetry → alert → incident → investigation works end to end on the fixture data.
- The four investigation tools are served over MCP, and OAuth2/RBAC is enforced on the incident API.
- The 50k events/s benchmark is recorded, with the target met or the bottleneck documented.
- Each service has tests, a README with run steps, and health endpoints.
- Open decisions in [architecture.md §8](architecture.md#8-decisions) are closed or explicitly deferred.
