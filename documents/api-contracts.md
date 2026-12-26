# API Contracts

Every HTTP and internal API in OpsPilot: what each service does, and for each endpoint the request and response. Payload shapes for events and alerts are in [event-schema.md](event-schema.md).

Items marked **(design)** are not in the earlier draft. They are proposed here so every endpoint has a full request and response.

---

## 0. Conventions

| Topic | Rule |
|-------|------|
| Base path | `/v1/...` on every service. |
| Format | `application/json; charset=utf-8`. |
| Auth | `Authorization: Bearer <JWT>` for humans (OAuth2). Services use a client-credential token. Health endpoints are open. |
| IDs | UUID v4, except incidents (`INC-n`), investigations (`INV-n`), and alert rules (slug). |
| Timestamps | RFC 3339 UTC, millisecond precision. |
| Pagination | `?limit=` (default 50, max 500), `?cursor=`. Response has `next_cursor` (`null` at end). |
| Idempotency | Mutating endpoints accept `Idempotency-Key`. Repeats within 24 h return the original result (NFR-07). |
| Versioning | Breaking change → `/v2`. Added fields are non-breaking. |

### 0.1 Error response (RFC 7807)

```json
{
  "type": "https://opspilot.dev/errors/validation",
  "title": "Validation failed",
  "status": 422,
  "detail": "severity must be one of: info, warning, critical",
  "instance": "/v1/alert-rules",
  "errors": [{ "field": "severity", "message": "invalid value" }]
}
```

| Status | Meaning |
|--------|---------|
| 400 | Malformed JSON or headers. |
| 401 | Missing or invalid token. |
| 403 | Token valid, role or scope missing. |
| 404 | Not found. |
| 409 | State conflict. |
| 413 | Body or batch over limit. |
| 422 | Validation failed. |
| 429 | Rate limited (`Retry-After` set). |
| 503 | Dependency down (Kafka, ClickHouse, DB). Retry with backoff. |

### 0.2 Roles and scopes

| Role | Can |
|------|-----|
| `viewer` | Read incidents, alerts, investigations, teams, rules. |
| `responder` | Viewer + acknowledge, resolve, add notes, create incidents, start investigations. |
| `rule-admin` | Viewer + manage alert rules. |
| `admin` | All, including teams, on-call, service tokens. |

Service scopes (token `scope` claim): `telemetry:write`, `telemetry:read`, `internal`, `admin`.

---

## 1. Services at a glance

| Service | Port | Stack | What it does | Called by | Exposure |
|---------|------|-------|--------------|-----------|----------|
| [`opspilot-collector`](#2-collector-opspilot-collector) | 8080 | Go | Receives telemetry over HTTP, validates it, publishes to Kafka. Sends bad events to the DLQ. | Instrumented apps | Public (service token) |
| [`opspilot-alert-engine`](#3-alert-engine-opspilot-alert-engine) | 8081 | Go | Reads telemetry from Kafka, evaluates rules, dedupes by fingerprint, emits `firing` / `resolved` transitions. Never opens incidents. | Nothing over HTTP (Kafka only) | Internal (status + health) |
| [`opspilot-incident-api`](#4-incident-api-opspilot-incident-api) | 8082 | Spring Boot | System of record. Incidents, alert rules, teams, on-call, audit, investigations, OAuth2/RBAC. Opens incidents from alerts. | Engineers, UI, CLI, agent | Public (OAuth2) |
| [`opspilot-investigation-agent`](#5-investigation-agent-opspilot-investigation-agent) | 8083 | Python | Runs bounded investigations. Serves read-only tools over MCP. Writes evidence-backed results to the incident API. | Incident API | Internal |

Data path: apps → collector → Kafka `telemetry` → alert engine → Kafka `alerts` → incident API → agent → incident API.

---

## 2. Collector: `opspilot-collector`

Port `8080`. Stateless. Accepts telemetry from instrumented apps.

### 2.1 `POST /v1/telemetry/batch`

Ingest up to 1,000 events in one request.

- **Auth:** service token, scope `telemetry:write`.
- **Limits:** 1,000 events and 1 MB per request. Larger → `413`.

**Request**

```http
POST /v1/telemetry/batch
Authorization: Bearer <service-token>
Content-Type: application/json
```

```json
{
  "events": [
    { "schema_version": "1.0", "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d", "event_type": "log", "service": "payment-service", "environment": "prod", "timestamp": "2026-11-22T14:02:11.482Z", "severity": "ERROR", "payload": { "message": "db connection timeout" } },
    { "schema_version": "1.0", "event_id": "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e", "event_type": "metric", "service": "payment-service", "environment": "prod", "timestamp": "2026-11-22T14:02:11.000Z", "payload": { "name": "http_5xx_error_rate", "kind": "gauge", "value": 12.4, "unit": "percent" } }
  ]
}
```

**Response `202 Accepted`** (accepted events are acked by Kafka)

```json
{
  "accepted": 1,
  "rejected": 1,
  "results": [
    { "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d", "status": "accepted" },
    {
      "event_id": "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e",
      "status": "rejected",
      "error": { "code": "VALIDATION_FAILED", "message": "value must be finite", "field": "payload.value" }
    }
  ]
}
```

Rules:

- `results` lists every `event_id` in the request. Rejected events are never published.
- Whole request returns `503` if Kafka is down. Client retries the whole batch; `event_id` dedupes.
- `429` + `Retry-After` when the bounded internal queue is full (NFR-06).

### 2.2 `POST /v1/telemetry/event`

Single-event wrapper around 2.1.

- **Auth:** service token, scope `telemetry:write`.

**Request:** one envelope object (see [event-schema.md §1](event-schema.md#1-telemetry-envelope)).

**Response `202`:**

```json
{ "accepted": 1, "rejected": 0, "results": [{ "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d", "status": "accepted" }] }
```

Same errors as 2.1. Open question: needed in v1, or batch only.

### 2.3 `GET /health/live`

- **Auth:** none.
- **Response `200`:** `{ "status": "UP" }`. Returned whenever the process serves requests.

### 2.4 `GET /health/ready`

- **Auth:** none.
- **Response `200`:** `{ "status": "UP", "kafka": "connected" }`.
- **Response `503`:** `{ "status": "DOWN", "kafka": "disconnected" }`.

### 2.5 `GET /metrics`

- **Auth:** none (internal network only).
- **Response `200`:** Prometheus text format (NFR-09).

### 2.6 Service token

Issued by the incident API (see [§6.2](#62-post-internalservice-tokens)). Scope `telemetry:write`. Lifetime 1 h; the sender renews it.

---

## 3. Alert engine: `opspilot-alert-engine`

Port `8081`. Internal. No public write API. Rules come from the incident API through the compacted topic `opspilot.rules.v1`, with a 60 s poll as fallback.

### 3.1 `GET /v1/alert-engine/status`

- **Auth:** scope `telemetry:read` or `admin`.
- **Request:** no body.

**Response `200`:**

```json
{
  "rules_loaded": 42,
  "active_alerts": 3,
  "consumer_lag": { "opspilot.telemetry.v1": 120 },
  "last_rule_reload": "2026-11-22T14:00:00.000Z"
}
```

### 3.2 Health and metrics

`GET /health/live`, `GET /health/ready`, `GET /metrics`. Same request and response as [§2.3–2.5](#23-get-healthlive), on port `8081`.

### 3.3 Output (Kafka only, no HTTP)

The engine publishes alert events to `opspilot.alerts.v1` (shape in [event-schema.md §5](event-schema.md#5-alert-event)). It emits `firing` once on entry and `resolved` once on exit. It does not re-emit while the condition holds.

---

## 4. Incident API: `opspilot-incident-api`

Port `8082`. Spring Boot. System of record. Owns incidents, alert rules, teams, on-call, audit, and investigation records.

### 4.1 Incidents

#### 4.1.1 `GET /v1/incidents`

- **Role:** `viewer`.
- **Query:** `status` (`open`, `acknowledged`, `resolved`; repeatable), `service`, `environment`, `severity`, `team_id`, `since`, `limit`, `cursor`.

**Response `200`:**

```json
{
  "items": [
    {
      "id": "INC-1001",
      "title": "payment-service: http_5xx_error_rate above threshold",
      "status": "open",
      "severity": "critical",
      "service": "payment-service",
      "environment": "prod",
      "team_id": "payments",
      "opened_at": "2026-11-22T14:02:30.000Z",
      "acknowledged_at": null,
      "resolved_at": null,
      "alert_count": 3,
      "investigation_status": "completed"
    }
  ],
  "next_cursor": null
}
```

#### 4.1.2 `POST /v1/incidents` (manual create)

- **Role:** `responder`.

**Request:**

```json
{
  "title": "Checkout slow in prod",
  "service": "payment-service",
  "environment": "prod",
  "severity": "warning",
  "team_id": "payments",
  "description": "optional"
}
```

**Response `201`**, with header `Location: /v1/incidents/INC-1002`:

```json
{ "id": "INC-1002", "status": "open", "opened_at": "2026-11-22T14:10:00.000Z", "...": "other fields as in 4.1.1" }
```

**Errors:** `422` on invalid or missing fields.

#### 4.1.3 `GET /v1/incidents/{id}`

- **Role:** `viewer`.

**Response `200`:** the incident from 4.1.1, plus:

```json
{
  "id": "INC-1001",
  "status": "open",
  "...": "other fields as in 4.1.1",
  "alerts": [
    { "alert_id": "a1b2c3d4-0000-4000-8000-000000000001", "rule_id": "payment-error-rate", "state": "firing", "attached_at": "2026-11-22T14:02:30.000Z" }
  ],
  "timeline": [
    { "id": "TL-1", "type": "created", "actor": "system", "at": "2026-11-22T14:02:30.000Z", "body": null }
  ],
  "investigations": [
    { "id": "INV-0042", "status": "completed" }
  ]
}
```

**Errors:** `404` if unknown.

#### 4.1.4 `POST /v1/incidents/{id}/acknowledge`

- **Role:** `responder`. Allowed from `open` only.
- **Request:** no body.

**Response `200`:**

```json
{ "id": "INC-1001", "status": "acknowledged", "acknowledged_at": "2026-11-22T14:06:00.000Z" }
```

**Errors:** `409` if status is not `open`.

#### 4.1.5 `POST /v1/incidents/{id}/resolve`

- **Role:** `responder`. Allowed from `open` or `acknowledged`.

**Request:**

```json
{ "resolution_note": "Rolled back payment-service to 2.14.2" }
```

`resolution_note` is required.

**Response `200`:**

```json
{ "id": "INC-1001", "status": "resolved", "resolved_at": "2026-11-22T15:00:00.000Z" }
```

**Errors:** `409` if already `resolved`. `422` if the note is missing.

#### 4.1.6 `POST /v1/incidents/{id}/notes`

- **Role:** `responder`.

**Request:**

```json
{ "body": "Checked DB pool; looks saturated." }
```

Max 10 KB.

**Response `201`:**

```json
{ "id": "TL-7", "type": "note_added", "actor": "user-17", "at": "2026-11-22T14:20:00.000Z", "body": "Checked DB pool; looks saturated." }
```

#### 4.1.7 `GET /v1/incidents/{id}/timeline`

- **Role:** `viewer`.
- **Query:** `limit`, `cursor`.

**Response `200`:**

```json
{
  "items": [
    { "id": "TL-1", "type": "created", "actor": "system", "at": "2026-11-22T14:02:30.000Z", "body": null },
    { "id": "TL-2", "type": "investigation_completed", "actor": "agent", "at": "2026-11-22T14:04:10.000Z", "body": "INV-0042" }
  ],
  "next_cursor": null
}
```

`type` is one of: `created`, `alert_attached`, `acknowledged`, `resolved`, `note_added`, `investigation_started`, `investigation_completed`, `investigation_failed`.

### 4.2 Alerts (read)

#### 4.2.1 `GET /v1/alerts`

- **Role:** `viewer`.
- **Query:** `state` (`firing`, `resolved`), `service`, `environment`, `rule_id`, `since`, `limit`, `cursor`.

**Response `200`:**

```json
{
  "items": [
    {
      "alert_id": "a1b2c3d4-0000-4000-8000-000000000001",
      "fingerprint": "sha256:9c1e...",
      "rule_id": "payment-error-rate",
      "state": "firing",
      "service": "payment-service",
      "environment": "prod",
      "severity": "critical",
      "value": 35.2,
      "threshold": 10,
      "started_at": "2026-11-22T14:02:00.000Z",
      "observed_at": "2026-11-22T14:05:00.000Z"
    }
  ],
  "next_cursor": null
}
```

Full shape: [event-schema.md §5](event-schema.md#5-alert-event).

### 4.3 Incident creation from alerts (Kafka, no HTTP)

The incident API consumes `opspilot.alerts.v1`:

- `firing`, no open incident for the fingerprint → open a new incident.
- `firing`, open incident for the fingerprint → attach the alert, no new incident (NFR-07).
- `resolved` → if all alerts on the incident are resolved, mark it for auto-resolve. A human confirms with 4.1.5 unless the team enables auto-resolve.
- Idempotent on `alert_id`.

### 4.4 Investigations

#### 4.4.1 `POST /v1/incidents/{id}/investigations`

- **Role:** `responder`. `trigger: "auto"` is allowed only with a system token.

**Request:**

```json
{ "trigger": "manual" }
```

**Response `202`:**

```json
{
  "id": "INV-0042",
  "incident_id": "INC-1001",
  "status": "running",
  "started_at": "2026-11-22T14:03:00.000Z",
  "links": { "self": "/v1/investigations/INV-0042" }
}
```

**Errors:** `409` with the existing running `id` if one already runs for this incident.

#### 4.4.2 `GET /v1/investigations/{id}`

- **Role:** `viewer`.

**Response `200`, `status: "completed"`:**

```json
{
  "id": "INV-0042",
  "incident_id": "INC-1001",
  "status": "completed",
  "summary": "Payment API error rate increased significantly.",
  "observations": [
    "HTTP 5xx errors increased from 1% to 35%.",
    "Database timeout errors increased.",
    "A deployment occurred four minutes before the incident."
  ],
  "possible_root_causes": [
    {
      "description": "Database connection handling issue",
      "confidence": "medium",
      "evidence": [
        { "type": "log_query", "ref": "q-901", "summary": "142 timeout logs in 5m" },
        { "type": "metric_query", "ref": "m-212", "summary": "p95 latency 2.4s" },
        { "type": "deploy", "ref": "deploy-7781", "summary": "payment-service 2.14.3 at 13:58Z" }
      ]
    }
  ],
  "insufficient_evidence": false,
  "tool_calls": 7,
  "started_at": "2026-11-22T14:03:00.000Z",
  "finished_at": "2026-11-22T14:04:10.000Z"
}
```

**Response `200`, `status: "running"`:** same fields, with `summary`, `observations`, and `possible_root_causes` as `null`, and `finished_at: null`.

**Response `200`, `status: "failed"`:** same fields, plus `error` (problem object, §0.1), for example `"error": { "code": "BUDGET_EXCEEDED", "detail": "20 tool calls used" }`.

Rules enforced before a result is stored:

- Each `possible_root_causes[].evidence` array is non-empty (NFR-12). Causes without evidence are dropped.
- If no cause meets the threshold: `possible_root_causes: []` and `insufficient_evidence: true` (NFR-13).
- `observations` contain only facts traceable to a tool `ref`.

#### 4.4.3 `GET /v1/incidents/{id}/investigations`

- **Role:** `viewer`.
- **Query:** `limit`, `cursor`.

**Response `200`:**

```json
{
  "items": [
    { "id": "INV-0042", "status": "completed", "started_at": "2026-11-22T14:03:00.000Z", "finished_at": "2026-11-22T14:04:10.000Z", "insufficient_evidence": false }
  ],
  "next_cursor": null
}
```

### 4.5 Alert rules

Rule shape: [event-schema.md §7](event-schema.md#7-alert-rule-stored-definition).

#### 4.5.1 `GET /v1/alert-rules`

- **Role:** `viewer`.
- **Query:** `service`, `environment`, `enabled`, `limit`, `cursor`.

**Response `200`:**

```json
{
  "items": [
    { "id": "payment-error-rate", "name": "payment-error-rate", "service": "payment-service", "environment": "prod", "metric": "http_5xx_error_rate", "condition": "greater_than", "threshold": 10, "evaluation_window": "5m", "severity": "critical", "enabled": true }
  ],
  "next_cursor": null
}
```

#### 4.5.2 `POST /v1/alert-rules`

- **Role:** `rule-admin`.

**Request:**

```json
{
  "id": "payment-error-rate",
  "name": "payment-error-rate",
  "service": "payment-service",
  "environment": "prod",
  "metric": "http_5xx_error_rate",
  "condition": "greater_than",
  "threshold": 10,
  "evaluation_window": "5m",
  "severity": "critical",
  "enabled": true
}
```

**Response `201`:** the saved rule (same shape). Publishes a change to `opspilot.rules.v1`.

**Errors:** `409` if `id` is taken. `422` if `evaluation_window` is not `1m`–`1h`, `condition` is not `greater_than | less_than | equals`, or `threshold` is not finite.

#### 4.5.3 `GET /v1/alert-rules/{id}`

- **Role:** `viewer`.

**Response `200`:** the rule (shape in 4.5.1). **`404`** if unknown.

#### 4.5.4 `PUT /v1/alert-rules/{id}`

- **Role:** `rule-admin`. Full replace.

**Request:** full rule body as in 4.5.2. `id` must match the path.

**Response `200`:** the saved rule. Publishes a change to `opspilot.rules.v1`.

**Errors:** `404` if unknown. `422` as in 4.5.2.

#### 4.5.5 `PATCH /v1/alert-rules/{id}`

- **Role:** `rule-admin`. Partial update.

**Request:**

```json
{ "enabled": false }
```

**Response `200`:** the full rule after the change. Publishes to `opspilot.rules.v1`.

#### 4.5.6 `DELETE /v1/alert-rules/{id}`

- **Role:** `rule-admin`.
- **Request:** no body.

**Response `204`:** no body. Existing incidents keep their links; the rule stops evaluating.

### 4.6 Teams

#### 4.6.1 `GET /v1/teams`

- **Role:** `viewer`.

**Response `200`:**

```json
{
  "items": [{ "id": "payments", "name": "Payments" }],
  "next_cursor": null
}
```

#### 4.6.2 `POST /v1/teams`

- **Role:** `admin`.

**Request:**

```json
{ "id": "payments", "name": "Payments" }
```

**Response `201`:** `{ "id": "payments", "name": "Payments" }`.

**Errors:** `409` if `id` is taken.

### 4.7 On-call

#### 4.7.1 `GET /v1/teams/{id}/oncall`

- **Role:** `viewer`.

**Response `200`:**

```json
{
  "team_id": "payments",
  "primary": "user-id-1",
  "secondary": "user-id-2",
  "effective_from": "2026-11-22T00:00:00.000Z"
}
```

**Errors:** `404` if the team is unknown.

#### 4.7.2 `PUT /v1/teams/{id}/oncall`

- **Role:** `admin`.

**Request:**

```json
{ "primary": "user-id-1", "secondary": "user-id-2", "effective_from": "2026-11-22T00:00:00.000Z" }
```

**Response `200`:** the saved on-call record (same shape as 4.7.1).

### 4.8 Health

| Method | Path | Response |
|--------|------|----------|
| `GET` | `/actuator/health/liveness` | `200` `{ "status": "UP" }` |
| `GET` | `/actuator/health/readiness` | `200` `{ "status": "UP" }`; `503` when PostgreSQL or Kafka is down. |
| `GET` | `/actuator/prometheus` | `200` Prometheus text format (NFR-09). |

---

## 5. Investigation agent: `opspilot-investigation-agent`

Port `8083`. Python (FastAPI). Internal. Called only by the incident API.

### 5.1 `POST /v1/runs`

- **Auth:** service token, scope `internal`.

**Request:**

```json
{
  "investigation_id": "INV-0042",
  "incident_id": "INC-1001",
  "time_range": { "from": "2026-11-22T13:50:00.000Z", "to": "2026-11-22T14:05:00.000Z" }
}
```

**Response `202`:**

```json
{ "run_id": "run-3f9a", "investigation_id": "INV-0042", "status": "running" }
```

**Errors:** `409` if a run already exists for this `investigation_id`. `422` if `time_range.to` is before `time_range.from`.

When the run ends, the agent calls the incident API (§6.1). A run that exceeds 120 s or 20 tool calls ends as `failed` with `BUDGET_EXCEEDED`.

### 5.2 `GET /v1/runs/{run_id}` (design)

- **Auth:** service token, scope `internal`.

**Response `200`:**

```json
{ "run_id": "run-3f9a", "investigation_id": "INV-0042", "status": "running", "tool_calls": 4, "started_at": "2026-11-22T14:03:00.000Z" }
```

`status` is `running`, `completed`, or `failed`. **`404`** if unknown.

### 5.3 Health

`GET /health/live`, `GET /health/ready`, `GET /metrics`. Same request and response as [§2.3–2.5](#23-get-healthlive), on port `8083`.

### 5.4 MCP tools (bounded, read-only)

Served by the agent over MCP (D10). Clients call `tools/list` and `tools/call`. The agent has no database credentials (NFR-08). Each tool result carries a `ref`, and evidence in an investigation must cite these refs.

| Tool | Backend | Input | Limits |
|------|---------|-------|--------|
| `search_logs` | ClickHouse `logs` | `service`, `environment`, `query`, `time_range`, `limit` | ≤ 500 rows, 5 s, range ≤ 6 h |
| `query_metrics` | ClickHouse `metrics` | `service`, `environment`, `metric`, `time_range`, `step` | ≤ 1,000 points, 5 s |
| `list_deploys` | Deploy history | `service`, `environment`, `time_range` | ≤ 100 entries, 3 s |
| `get_incident_context` | Incident API (read) | `incident_id` | — |

`time_range` is `{ "from": "<RFC3339>", "to": "<RFC3339>" }`.

Errors for any tool: `BUDGET_EXCEEDED` (more than 20 calls or 120 s), `TIMEOUT` (backend over its limit), `BACKEND_UNAVAILABLE` (ClickHouse, deploy source, or incident API down).

#### 5.4.1 `search_logs`

**Request:**

```json
{
  "name": "search_logs",
  "arguments": {
    "service": "payment-service",
    "environment": "prod",
    "query": "timeout",
    "time_range": { "from": "2026-11-22T13:55:00.000Z", "to": "2026-11-22T14:05:00.000Z" },
    "limit": 100
  }
}
```

**Response:**

```json
{
  "ref": "q-901",
  "total": 142,
  "rows": [
    { "timestamp": "2026-11-22T14:02:11.482Z", "severity": "ERROR", "message": "db connection timeout after 5000ms" }
  ]
}
```

#### 5.4.2 `query_metrics`

**Request:**

```json
{
  "name": "query_metrics",
  "arguments": {
    "service": "payment-service",
    "environment": "prod",
    "metric": "p95_latency_ms",
    "time_range": { "from": "2026-11-22T13:55:00.000Z", "to": "2026-11-22T14:05:00.000Z" },
    "step": "1m"
  }
}
```

**Response:**

```json
{
  "ref": "m-212",
  "points": [
    { "timestamp": "2026-11-22T14:02:00.000Z", "value": 2400 }
  ]
}
```

#### 5.4.3 `list_deploys`

**Request:**

```json
{
  "name": "list_deploys",
  "arguments": {
    "service": "payment-service",
    "environment": "prod",
    "time_range": { "from": "2026-11-22T12:00:00.000Z", "to": "2026-11-22T14:05:00.000Z" }
  }
}
```

**Response:**

```json
{
  "ref": "deploy-7781",
  "deploys": [
    { "id": "deploy-7781", "version": "2.14.3", "deployed_at": "2026-11-22T13:58:00.000Z" }
  ]
}
```

A fixture is acceptable for month one (see [roadmap.md](roadmap.md)).

#### 5.4.4 `get_incident_context`

**Request:**

```json
{ "name": "get_incident_context", "arguments": { "incident_id": "INC-1001" } }
```

**Response:**

```json
{
  "ref": "ctx-1001",
  "incident": {
    "id": "INC-1001",
    "title": "payment-service: http_5xx_error_rate above threshold",
    "status": "open",
    "severity": "critical",
    "service": "payment-service",
    "environment": "prod",
    "opened_at": "2026-11-22T14:02:30.000Z"
  },
  "alerts": [
    { "alert_id": "a1b2c3d4-0000-4000-8000-000000000001", "rule_id": "payment-error-rate", "value": 35.2, "threshold": 10 }
  ]
}
```

---

## 6. Internal endpoints (service-to-service)

Not exposed through any public gateway. Require scope `internal`.

### 6.1 `PUT /internal/investigations/{id}/result`

- **Caller:** investigation agent.

**Request:** the investigation result, without `id`, `incident_id`, and `links` (fields as in [§4.4.2](#442-get-v1investigationsid)):

```json
{
  "status": "completed",
  "summary": "Payment API error rate increased significantly.",
  "observations": ["HTTP 5xx errors increased from 1% to 35%."],
  "possible_root_causes": [
    {
      "description": "Database connection handling issue",
      "confidence": "medium",
      "evidence": [{ "type": "log_query", "ref": "q-901", "summary": "142 timeout logs in 5m" }]
    }
  ],
  "insufficient_evidence": false,
  "tool_calls": 7,
  "finished_at": "2026-11-22T14:04:10.000Z"
}
```

For a failed run: `{ "status": "failed", "error": { "code": "BUDGET_EXCEEDED", "detail": "20 tool calls used" } }`.

**Response `200`:**

```json
{ "id": "INV-0042", "status": "completed" }
```

**Errors:** `404` if the investigation is unknown. `409` if it is already finished with a different result. Sending the same result again returns `200`.

### 6.2 `POST /internal/service-tokens`

- **Caller:** admin tooling. Role `admin`.

**Request:**

```json
{ "client_id": "collector-prod-1", "scope": "telemetry:write" }
```

**Response `201`:**

```json
{ "client_id": "collector-prod-1", "scope": "telemetry:write", "access_token": "eyJhbGciOi...", "expires_in": 3600 }
```

**Errors:** `409` if `client_id` exists. `422` if `scope` is not `telemetry:write`, `telemetry:read`, or `internal`.

---

## 7. Kafka contracts

Topics and message shapes: [event-schema.md §4](event-schema.md#4-kafka-messages). Consumer group naming: `opspilot.<service>.<purpose>`, for example `opspilot.alert-engine.telemetry`.

---

## 8. Open questions

- Auto-resolve policy default (per team vs global).
- Whether `POST /v1/telemetry/event` is needed in v1, or only the batch endpoint.
- Deploy history source for `list_deploys` (CI webhook vs Kubernetes API).
