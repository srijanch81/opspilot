# API Contracts

HTTP and internal interfaces for OpsPilot services. Payload shapes for events and alerts are defined in [event-schema.md](event-schema.md) and not repeated here.

Conventions apply to all services unless stated otherwise.

---

## 0. Conventions

| Topic | Rule |
|-------|------|
| Base path | `/v1/...` on every service. |
| Format | `application/json; charset=utf-8`. |
| Auth | `Authorization: Bearer <JWT>` (OAuth2). Collector ingest uses a service token (see §1.3). Health endpoints are unauthenticated. |
| IDs | UUID v4 unless the resource has a human slug (alert rules). |
| Timestamps | RFC 3339 UTC, millisecond precision. |
| Pagination | `?limit=` (default 50, max 500) and `?cursor=`. Response includes `next_cursor` or `null`. |
| Errors | RFC 7807 `application/problem+json` (see §0.1). |
| Idempotency | Mutating endpoints accept `Idempotency-Key` header; repeats within 24 h return the original result (NFR-07). |
| Versioning | Breaking change → new `/v2`. Additive fields are non-breaking. |

### 0.1 Error response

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

| Status | When |
|--------|------|
| 400 | Malformed JSON or headers. |
| 401 | Missing or invalid token. |
| 403 | Token valid, role lacks permission (RBAC). |
| 404 | Resource not found. |
| 409 | State conflict (e.g. resolving an already-resolved incident). |
| 413 | Batch or payload over limit. |
| 422 | Validation failed. |
| 429 | Rate limited. Includes `Retry-After`. |
| 503 | Dependency down (Kafka, ClickHouse, DB). Retry with backoff. |

---

## 1. Collector: `opspilot-collector`

Port `8080`. Accepts telemetry from instrumented applications.

### 1.1 `POST /v1/telemetry/batch`

Ingest a batch of telemetry events.

**Limits:** max 1,000 events per request, max 1 MB body. Larger → `413`.

**Request**

```http
POST /v1/telemetry/batch
Authorization: Bearer <service-token>
Content-Type: application/json

{
  "events": [
    { "schema_version": "1.0", "event_id": "…", "event_type": "log", "...": "…" },
    { "schema_version": "1.0", "event_id": "…", "event_type": "metric", "...": "…" }
  ]
}
```

**Response `202 Accepted`** (events durably published to Kafka)

```json
{
  "accepted": 998,
  "rejected": 2,
  "results": [
    { "event_id": "…", "status": "accepted" },
    {
      "event_id": "…",
      "status": "rejected",
      "error": {
        "code": "VALIDATION_FAILED",
        "message": "timestamp is more than 24h in the future",
        "field": "timestamp"
      }
    }
  ]
}
```

Semantics:

- `202` means every accepted event was acknowledged by Kafka (NFR-04). Rejected events are not published.
- If Kafka is unavailable, the whole request returns `503`. The caller must retry the full batch; `event_id` deduplication makes retries safe.
- Partial success is possible: `results` always lists every `event_id` in the request.
- The collector applies backpressure: when its bounded internal queue is full, it returns `429` with `Retry-After` (NFR-06).

### 1.2 `POST /v1/telemetry/event`

Single-event convenience wrapper around §1.1. Same validation and responses; body is one envelope.

### 1.3 Service tokens

- Issued by `opspilot-incident-api` (OAuth2 client credentials).
- Scope: `telemetry:write`.
- Lifetime: 1 h, renewed by the sender.

### 1.4 `GET /health/live`, `GET /health/ready`, `GET /metrics`

- `live`: process is up. Always `200` when serving.
- `ready`: `200` only when Kafka producer is connected. Otherwise `503`.
- `metrics`: Prometheus format (NFR-09).

---

## 2. Alert engine: `opspilot-alert-engine`

Port `8081`. Internal service; no public write API.

### 2.1 Rule administration

Rules are owned by the incident API (§3.5). The alert engine reloads rules on a change event (`opspilot.rules.v1`, compacted topic) and on a 60 s poll fallback.

### 2.2 `GET /v1/alert-engine/status`

Read-only, requires `telemetry:read` or `admin` scope.

```json
{
  "rules_loaded": 42,
  "active_alerts": 3,
  "consumer_lag": { "opspilot.telemetry.v1": 120 },
  "last_rule_reload": "2026-11-22T14:00:00.000Z"
}
```

### 2.3 Output

Emits alert events to `opspilot.alerts.v1` (see [event-schema.md §5](event-schema.md#5-alert-event)). Nothing is called over HTTP.

### 2.4 Health and metrics

Same as §1.4.

---

## 3. Incident API: `opspilot-incident-api`

Port `8082`. Spring Boot. Owns incidents, alert rules, teams, on-call, and audit.

### 3.0 Roles (RBAC)

| Role | Permissions |
|------|-------------|
| `viewer` | Read incidents, alerts, investigations. |
| `responder` | Viewer + acknowledge / resolve incidents, add notes, run investigations. |
| `rule-admin` | Viewer + create/update/delete alert rules. |
| `admin` | All, including teams, users, service tokens. |

Scopes are issued in the JWT `scope` claim. The service checks scope and role on every request.

### 3.1 Incidents

#### `GET /v1/incidents`

Query: `status` (`open`, `acknowledged` or `resolved`; repeatable), `service`, `environment`, `severity`, `team_id`, `since` (timestamp), `limit`, `cursor`.

**Response `200`**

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

#### `GET /v1/incidents/{id}`

Returns the incident plus `alerts`, `timeline`, and `investigations` (summaries, not full results).

#### `POST /v1/incidents`

Manual incident creation. Requires `responder`. Body: `title`, `service`, `environment`, `severity`, `team_id`, optional `description`. Returns `201` with `Location` header.

#### `POST /v1/incidents/{id}/acknowledge`

Requires `responder`. Body: none. Allowed from `open` only.
- `200` on success.
- `409` if status is not `open`.

#### `POST /v1/incidents/{id}/resolve`

Requires `responder`. Body: `{ "resolution_note": "string, required" }`. Allowed from `open` or `acknowledged`.
- `200` on success.
- `409` if already `resolved`.

#### `POST /v1/incidents/{id}/notes`

Requires `responder`. Body: `{ "body": "string, max 10 KB" }`. Adds a timeline entry.

#### `GET /v1/incidents/{id}/timeline`

Ordered audit entries: `created`, `alert_attached`, `acknowledged`, `resolved`, `note_added`, `investigation_started`, `investigation_completed`, `investigation_failed`.

### 3.2 Alerts (read)

#### `GET /v1/alerts`

Query: `state` (`firing` or `resolved`), `service`, `environment`, `rule_id`, `since`, `limit`, `cursor`. Returns alert events as stored (shape per [event-schema.md §5](event-schema.md#5-alert-event)).

### 3.3 Incident creation from alerts (internal)

The incident API consumes `opspilot.alerts.v1`. It does not expose an HTTP endpoint for this.

Rules:

- A `firing` alert with a fingerprint that has no open incident opens a new incident.
- A `firing` alert whose fingerprint matches an open incident attaches to it (no new incident) (NFR-07).
- A `resolved` alert marks its attached incident for auto-resolve only if all its alerts are resolved; a human still confirms (`resolve` endpoint) unless the team enables auto-resolve.
- Consumer is idempotent on `alert_id`.

### 3.4 Investigations

#### `POST /v1/incidents/{id}/investigations`

Requires `responder`. Starts an investigation. Body: `{ "trigger": "manual" | "auto" }` (`auto` only via system token).

**Response `202`**

```json
{
  "id": "INV-0042",
  "incident_id": "INC-1001",
  "status": "running",
  "started_at": "2026-11-22T14:03:00.000Z",
  "links": { "self": "/v1/investigations/INV-0042" }
}
```

Only one running investigation per incident. A second request returns `409` with the existing `id`.

#### `GET /v1/investigations/{id}`

**Response `200`** (when `status` is `completed`):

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
  "finished_at": "2026-11-22T14:04:10.000Z"
}
```

Rules enforced by the agent before a result is stored:

- Every `possible_root_causes[].evidence` array is non-empty (NFR-12). Claims without evidence are dropped.
- If no cause reaches the evidence threshold, `possible_root_causes` is `[]` and `insufficient_evidence` is `true` (NFR-13).
- `observations` only contain facts traceable to a tool result.

`status` values: `running`, `completed`, `failed`. Failed runs include `error` (problem object, §0.1).

#### `GET /v1/incidents/{id}/investigations`

List of investigation summaries for the incident.

### 3.5 Alert rules

#### `GET /v1/alert-rules`

Query: `service`, `environment`, `enabled`, `limit`, `cursor`.

#### `POST /v1/alert-rules`

Requires `rule-admin`. Body is the rule shape in [event-schema.md §7](event-schema.md#7-alert-rule-stored-definition). Returns `201`.

Validation: `id` unique (`409` if taken), `evaluation_window` in `1m`–`1h`, `condition` in the allowed set, `threshold` finite.

#### `GET /v1/alert-rules/{id}`

#### `PUT /v1/alert-rules/{id}`

Full replace. Requires `rule-admin`. Publishes a change to `opspilot.rules.v1`.

#### `PATCH /v1/alert-rules/{id}`

Partial update, e.g. `{ "enabled": false }`. Requires `rule-admin`.

#### `DELETE /v1/alert-rules/{id}`

Requires `rule-admin`. Returns `204`. Existing incidents keep their links; the rule stops evaluating.

### 3.6 Teams and on-call

| Method | Path | Role |
|--------|------|------|
| `GET` | `/v1/teams` | viewer |
| `POST` | `/v1/teams` | admin |
| `GET` | `/v1/teams/{id}/oncall` | viewer |
| `PUT` | `/v1/teams/{id}/oncall` | admin |

`PUT /v1/teams/{id}/oncall` body: `{ "primary": "user-id", "secondary": "user-id", "effective_from": "timestamp" }`.

### 3.7 Health

`GET /actuator/health/liveness`, `GET /actuator/health/readiness`, `GET /actuator/prometheus` (Spring Boot Actuator, NFR-09).

---

## 4. Investigation agent: `opspilot-investigation-agent`

Port `8083`. Internal. Called by the incident API. Not exposed to end users.

### 4.1 `POST /v1/runs`

Body: `{ "investigation_id": "INV-0042", "incident_id": "INC-1001", "time_range": { "from": "…", "to": "…" } }`.

Returns `202` with `run_id`. The agent writes the final result back to the incident API (`PUT /internal/investigations/{id}/result`). The incident API is the source of truth.

### 4.2 Tools (bounded, read-only)

The agent calls these tools only. It has no direct database access (NFR-08, requirement 7). The tools are served by an MCP server hosted in the agent (D10): clients discover them with `tools/list` and call them with `tools/call`. The input names in the table below are the tool's JSON Schema properties.

| Tool | Input | Backend | Limits |
|------|-------|---------|--------|
| `search_logs` | `service`, `environment`, `query`, `time_range`, `limit` | ClickHouse `logs` | max 500 rows, 5 s timeout, time range ≤ 6 h |
| `query_metrics` | `service`, `environment`, `metric`, `time_range`, `step` | ClickHouse `metrics` | max 1,000 points, 5 s timeout |
| `list_deploys` | `service`, `environment`, `time_range` | deploy history API | max 100 entries, 3 s timeout |
| `get_incident_context` | `incident_id` | incident API (read) | — |

Each tool returns a `ref` ID stored with the run. Evidence in the result must cite these refs.

Tool budget per run: max 20 calls, max 120 s wall time. Exceeding either ends the run with `status: failed` and `error.code: BUDGET_EXCEEDED`.

### 4.3 Health

§1.4 paths on port `8083`.

---

## 5. Internal endpoints (service-to-service)

Not exposed through any public gateway. Require the `internal` scope.

| Method | Path | Caller | Purpose |
|--------|------|--------|---------|
| `PUT` | `/internal/investigations/{id}/result` | investigation agent | store final result |
| `POST` | `/internal/service-tokens` | admin tooling | mint collector tokens |

---

## 6. Kafka contracts

Topics and message shapes are in [event-schema.md §4](event-schema.md#4-kafka-messages). Consumer group naming: `opspilot.<service>.<purpose>`, e.g. `opspilot.alert-engine.telemetry`.

---

## 7. Open questions

- Auto-resolve policy default (per team vs global).
- Whether `POST /v1/telemetry/event` is needed in v1 or only the batch endpoint.
- Deploy history source (CI webhook vs Kubernetes API) for `list_deploys`.
