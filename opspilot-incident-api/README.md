# opspilot-incident-api

The system of record for incidents. It turns alerts into incidents, tracks their lifecycle, manages teams and on-call, enforces access control, and starts AI investigations.

> Status: planning. This repo holds only this README. No code yet.

| | |
|---|---|
| **Role** | Incidents, rules, teams, on-call, audit, investigations, auth |
| **Language** | Java with Spring Boot |
| **Port** | `8082` |
| **State** | PostgreSQL (schema `incidents`). Only this service writes to it. |

Related docs: [architecture](../documents/architecture.md) (§2, §3.3, §3.4, §4.2, §6), [api-contracts](../documents/api-contracts.md), [roadmap](../documents/roadmap.md).

---

## 1. What it does

1. **Consumes alerts** from `opspilot.alerts.v1`.
2. **Opens an incident** for a firing alert that has no open incident for its fingerprint. Later alerts with the same fingerprint attach to that incident.
3. **Tracks the lifecycle:** `OPEN → ACKNOWLEDGED → RESOLVED`. Every action is written to the timeline.
4. **Manages rules** (CRUD) and publishes rule changes to `opspilot.rules.v1`.
5. **Manages teams and on-call** schedules.
6. **Starts investigations** on request, calls the investigation agent, and stores the result.

---

## 2. Requirements

| ID | What it means for this service |
|----|-------------------------------|
| FR 5 | Opens incidents from alerts. Attaches related alerts. Avoids duplicate incidents for one outage. Keeps severity, service, lifecycle, and timeline. |
| FR 6 | CRUD, list, and filter incidents. Acknowledge and resolve (resolve needs a note). Teams and on-call. OAuth2 and RBAC. Audit trail. |
| FR 3 | Stores and manages alert rules (CRUD, enable/disable, scope). |
| FR 9 | Stores investigation runs and results. Tracks `running`, `completed`, `failed`. Humans review findings. |
| NFR-07 | Replayed alerts do not create duplicate incidents. |
| NFR-08 | OAuth2 for humans, service tokens for services, RBAC, input validation. |
| NFR-09 | Metrics, structured logs, health, and traces. |
| NFR-10 | Owns the incident, team, and on-call concerns. Other services do not write its data. |
| NFR-11 | Incident-to-alert links and timestamps are consistent. |

---

## 3. Responsibilities

**Does:**

- Consume `opspilot.alerts.v1` idempotently.
- Open, attach, acknowledge, resolve, and timeline incidents.
- Store and publish alert rules.
- Manage users, teams, and on-call schedules.
- Validate tokens (JWT) and enforce roles.
- Create investigations, call the agent, and store its results.

**Does not:**

- Evaluate telemetry against rules. That is `opspilot-alert-engine`.
- Query logs or metrics. The investigation agent does that through bounded tools.
- Hold database credentials for ClickHouse.

---

## 4. Integration

| Direction | With | How |
|-----------|------|-----|
| In | `opspilot-alert-engine` | Kafka `opspilot.alerts.v1` (consume) |
| Out | `opspilot-alert-engine` | Kafka `opspilot.rules.v1` (publish rule changes). Also serves `GET` for the full rule list. |
| Out | `opspilot-investigation-agent` | HTTP. Starts a run and receives the result on an internal endpoint. |
| In | Engineers, UI, CLI | REST API with OAuth2 bearer tokens |
| In | Investigation agent | Internal endpoints with a service token |
| Depends on | PostgreSQL | Schema `incidents` |
| Depends on | OIDC provider (Keycloak locally) | Token issuance and JWT validation |
| Depends on | Kafka | Alerts and rules topics |

---

## 5. Tech stack

| Need | Choice |
|------|--------|
| Language and framework | Java with Spring Boot |
| HTTP API | Spring Web |
| Security | Spring Security, OAuth2 resource server (JWT), RBAC |
| Persistence | Spring Data JPA, PostgreSQL 16 |
| Schema migrations | Flyway |
| Kafka | Spring for Apache Kafka (listener and producer) |
| Calls to the agent | Spring `WebClient` (or `RestClient`) with timeout |
| Observability | Micrometer with Prometheus, OpenTelemetry tracing |
| Tests | JUnit; Testcontainers (PostgreSQL, Kafka) |
| Image | Multi-stage Dockerfile |

---

## 6. Implementation idea

Use layers: **controller → service → repository**. Keep Kafka listeners thin. They call a service and do not contain business logic.

### 6.1 Alert ingestion (idempotent)

```
on message from opspilot.alerts.v1:
  in one database transaction:
    if alert_id already exists → stop (replay, do nothing)
    insert alert row (unique on alert_id)
    if state == firing:
      if an OPEN or ACKNOWLEDGED incident exists for this fingerprint:
        attach alert to that incident
      else:
        create incident (OPEN), attach alert, add timeline entry
    if state == resolved:
      if the incident's alerts are all resolved → resolve incident, add timeline entry
  commit
  acknowledge the Kafka message
```

**Database guard:** a partial unique index on `incidents(fingerprint)` where status is not `RESOLVED`. This stops two open incidents for one fingerprint even under concurrency.

### 6.2 Incident lifecycle

```
OPEN ──acknowledge──► ACKNOWLEDGED ──resolve (needs note)──► RESOLVED
  └──────────────────resolve (needs note)─────────────────────┘
```

Each change writes a timeline entry with the actor, time, and note.

### 6.3 Investigations

```
POST /v1/incidents/{id}/investigations
  → insert investigation row, status = running
  → call agent (HTTP, with timeout 120 s)
  → return 202 with investigation id

agent calls back with result:
  → store result, status = completed (or insufficient_evidence)

if no result by the timeout:
  → status = failed; manual retry allowed
```

The incident API is the system of record for results. The agent does not write to PostgreSQL.

### 6.4 Rules

CRUD on `alert_rules`. Each change is written to the audit trail and published to `opspilot.rules.v1`. The alert engine also reads `GET /v1/rules` on its own schedule.

### 6.5 Security

- Humans log in through OIDC. The API validates the JWT and checks the role (`viewer`, `responder`, `admin`).
- Services use client-credential tokens with a narrow scope (`telemetry:write`, `internal`).
- Input is validated at the edge. Errors use RFC 7807 `application/problem+json`.

---

## 7. Main API endpoints

Full contracts: [api-contracts.md](../documents/api-contracts.md).

| Method | Path | Purpose | Role |
|--------|------|---------|------|
| `GET` | `/v1/incidents` | List and filter | `viewer` |
| `POST` | `/v1/incidents` | Create manually | `responder` |
| `GET` | `/v1/incidents/{id}` | Incident with alerts, timeline, investigations | `viewer` |
| `POST` | `/v1/incidents/{id}/acknowledge` | Acknowledge | `responder` |
| `POST` | `/v1/incidents/{id}/resolve` | Resolve (note required) | `responder` |
| `POST` | `/v1/incidents/{id}/notes` | Add a note | `responder` |
| `GET` | `/v1/incidents/{id}/timeline` | Audit timeline | `viewer` |
| `POST` | `/v1/incidents/{id}/investigations` | Start an investigation | `responder` |

---

## 8. Failure behaviour

| Situation | What happens |
|-----------|--------------|
| Incident API down | Alerts wait in `opspilot.alerts.v1`. No loss. |
| PostgreSQL down | Stop consuming. Return `503` on writes. |
| Agent down or slow | Investigation stays `running` until 120 s, then `failed`. Manual retry. |
| Duplicate alert (replay) | Ignored by `alert_id` check. No duplicate incident. |

---

## 9. Done when

- An alert on the topic opens exactly one incident.
- A second alert with the same fingerprint attaches to that incident.
- Replaying the same alerts creates no new rows.
- Acknowledge and resolve write timeline entries.
- Starting an investigation calls the agent and stores its result.
- A user without the right role gets `403`.

---

## 10. Open questions

- Team and on-call model: how detailed for P0? (Teams and users only, or on-call rotation too?)
- Which OIDC provider in production: Keycloak or another?
- Java package and Maven/Gradle group id: not set in docs.
