# Roadmap: first month (P0 scope)

A four-week plan to reach the P0 MVP from the [README](../README.md#mvp-priorities): ingestion → Kafka → ClickHouse, threshold alerts, incident creation and basic lifecycle, and AI investigation with evidence-backed summaries.

Requirement numbers refer to the Functional requirements in [README.md](../README.md#functional-requirements). Designs live in [architecture.md](architecture.md), [event-schema.md](event-schema.md), and [api-contracts.md](api-contracts.md).

---

## Start here

1. Close decision **D5** in [architecture.md](architecture.md#8-decisions): collector and alert engine language. Recommended: Java/Spring for both, so the stack is one JVM framework plus Python for the agent.
2. Build the local infrastructure with Docker Compose (Kafka, ClickHouse, PostgreSQL, Keycloak).

Everything else depends on these two.

---

## Week 1: Foundation

**Goal:** the local environment runs, and the data model exists.

- [ ] Close D5 in `architecture.md` (status: accepted).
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
- [ ] Rough load test to record a baseline. The 50k events/s target (NFR-01) is a P2 goal.

**Done when:** a curl batch lands in ClickHouse, and invalid events come back in `results` with the correct error codes.

**Decision needed this week:** where the ClickHouse writer lives. Simplest: a second consumer process in the collector repo.

---

## Week 3: Alerting and incidents (requirements 3–6)

**Goal:** a threshold breach produces one alert and one incident, and replays create nothing new.

- [ ] Alert engine: load rules, keep a sliding window per fingerprint, emit only on state change (`firing` / `resolved`) ([event-schema.md §5](event-schema.md#5-alert-event)).
- [ ] Alert engine consumes telemetry in partition order.
- [ ] Incident API (Spring Boot): PostgreSQL schema for incidents, alerts, timeline, and rules.
- [ ] Incident API: idempotent consumer on `alert_id`. Open a new incident, or attach by fingerprint to an open one (NFR-07).
- [ ] Incident API: acknowledge, resolve, notes, and timeline ([api-contracts.md §3.1](api-contracts.md#31-incidents)).
- [ ] Incident API: alert rule CRUD ([api-contracts.md §3.5](api-contracts.md#35-alert-rules)).
- [ ] OAuth2/RBAC stays stubbed this week. It moves to week 4.

**Done when:** a metric crosses a rule threshold → one alert → one incident. Replaying the same alert creates no duplicate.

---

## Week 4: AI investigation (requirements 7–9)

**Goal:** an incident gets an investigation whose every root cause cites real tool results.

- [ ] Agent (Python): tools `search_logs`, `query_metrics`, `list_deploys`, `get_incident_context` ([api-contracts.md §4.2](api-contracts.md#42-tools-bounded-read-only)).
- [ ] `list_deploys` may use a fixture or CI webhook. A fixture is enough for this month.
- [ ] Enforce budgets: 20 tool calls, 120 s wall time.
- [ ] Output matches the investigation schema ([api-contracts.md §3.4](api-contracts.md#34-investigations)). Drop any cause with no evidence (NFR-12). Return `insufficient_evidence` when warranted (NFR-13).
- [ ] Wire `POST /v1/incidents/{id}/investigations` and store the result.
- [ ] Start the evaluation set: 5 past incidents with known causes. This feeds requirement 10 later.
- [ ] Security hardening, if time allows: OAuth2 enforcement and RBAC on the incident API.

**Done when:** an incident produces an investigation, and every cause cites a real tool ref.

**Decision needed this week:** the model for the agent. Default: `claude-sonnet-5-6`, which is cheaper for tool-heavy loops. Confirm before starting.

---

## Not this month

- P1: RBAC enforcement hardening, retries and DLQ replay tooling, auto-resolve policy, audit history UI, full evaluation harness (requirements 10 and NFR-14).
- P2: 50k events/s tuning, horizontal scaling, richer failure recovery, dashboards.
- P3: auto-remediation, anomaly detection, multi-tenant isolation.

---

## Risks

| Risk | Mitigation |
|------|------------|
| The agent is the least certain part and can eat the week. | Timebox to 3 days. Cut `list_deploys` to a fixture first. |
| Nobody owns the ClickHouse writer. | Decide in week 2. Use a second consumer process in the collector repo. |
| The JVM and Python stacks split the team's attention. | Keep one JVM framework across collector, alert engine, and incident API. |
| Local resource use: Kafka, ClickHouse, Postgres, and Keycloak together are heavy. | Give Docker at least 8 GB RAM. Use profiles to start subsets. |
| Agent cost grows with tool-call loops. | Enforce the 20-call budget. Log tokens per investigation. |

---

## Definition of done for the month

- `docker compose up` runs the whole pipeline locally.
- Telemetry → alert → incident → investigation works end to end on the fixture data.
- Each service has tests, a README with run steps, and health endpoints.
- Open decisions in [architecture.md §8](architecture.md#8-decisions) are closed or explicitly deferred.
