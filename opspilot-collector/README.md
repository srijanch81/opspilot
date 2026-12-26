# opspilot-collector

The **collector** is the HTTP front door of OpsPilot. Instrumented applications send logs and metrics to it. It checks each event, publishes valid events to Kafka, and tells the sender exactly what was accepted and what was rejected.

Part of the OpsPilot pipeline. See [architecture.md](../documents/architecture.md) for the full system, [event-schema.md](../documents/event-schema.md) for the event formats, and [api-contracts.md](../documents/api-contracts.md) for all interfaces.

| Item | Value |
|------|-------|
| Stack | Go (`net/http`) |
| Port | `8080` |
| State | Stateless |
| Requirements | FR 1, 2 (ingest and async handoff); NFR-01, 03, 04, 06, 07, 09, 11 |
| Status | Week 2 of the roadmap (first code) |

---

## 1. Role

The collector does four things, and nothing else:

1. **Authenticate** the sender with a service token (scope `telemetry:write`).
2. **Validate** each event against the telemetry envelope and the log or metric payload rules. Invalid events are rejected one by one and are never published.
3. **Publish** valid events to Kafka topic `opspilot.telemetry.v1`, keyed by `<service>/<environment>`. It returns `202` only after Kafka acknowledges the write (NFR-04).
4. **Protect itself** with backpressure. It uses a bounded in-memory queue and returns `429` with `Retry-After` when the queue is full (NFR-06).

Failed processing is sent to the dead-letter topic `opspilot.telemetry.dlq.v1` with an error object.

**Not in scope for this service:**

- Alert evaluation. That belongs to `opspilot-alert-engine`, which reads the same topic.
- Querying logs or metrics. That is the investigation agent's job, through bounded tools.
- Incidents, teams, users, or rules. That belongs to `opspilot-incident-api`.

### 1.1 Processes in this repo

The roadmap places the ClickHouse writer in this repository as a **second process**:

| Process | Input | Output |
|---------|-------|--------|
| HTTP collector | HTTP telemetry from apps | Kafka `opspilot.telemetry.v1` (and DLQ) |
| ClickHouse writer | Kafka `opspilot.telemetry.v1` | ClickHouse `logs` and `metrics` tables, batch inserts (≤ 10k rows or 1 s) |

The writer has its own consumer group. A failed insert goes to the DLQ and does not block the topic.

---

## 2. API conventions

Every endpoint of this service follows the conventions in [api-contracts.md §0](../documents/api-contracts.md#0-conventions). Rules that matter most for the collector:

| Topic | Rule for this service |
|-------|----------------------|
| **Base path** | All business endpoints under `/v1/...`. Health and metrics sit at the root (`/health/...`, `/metrics`). |
| **Format** | Request and response bodies are `application/json; charset=utf-8`. |
| **Authentication** | `Authorization: Bearer <service-token>` on ingest endpoints. The token is an OAuth2 client-credentials token from `opspilot-incident-api`, scope `telemetry:write`, lifetime 1 h. The sender renews it. Health endpoints need no token. |
| **IDs** | `event_id` is a client-generated UUID v4. It is the deduplication key, so retries are safe (NFR-07). Ingest does not use the `Idempotency-Key` header; `event_id` is the only deduplication mechanism. |
| **Timestamps** | RFC 3339, UTC, millisecond precision (`2026-11-22T14:02:11.482Z`). Stored as sent (NFR-11). |
| **Limits** | Max **1,000 events** per request and max **1 MB** body. Over the limit returns `413`. |
| **Request-level errors** | RFC 7807 `application/problem+json` (see [api-contracts §0.1](../documents/api-contracts.md#01-error-response)). |
| **Per-event errors** | Not RFC 7807. Each rejected event gets an entry in `results` with an `error` object (`code`, `message`, `field`), as in [event-schema §6](../documents/event-schema.md#6-error-object). |
| **Partial success** | Allowed. `results` always lists every `event_id` in the request, accepted or rejected. |
| **Retries** | The sender retries the whole batch on `429` or `503`, honouring `Retry-After`. `event_id` deduplication makes the retry safe. |
| **Versioning** | Breaking change → new `/v2`. Additive optional fields are non-breaking. Consumers ignore unknown fields. |

### 2.1 Status codes

| Status | When |
|--------|------|
| `202 Accepted` | Request processed. Every accepted event is acknowledged by Kafka. |
| `400` | Malformed JSON or headers. |
| `401` | Missing or invalid service token. |
| `403` | Token is valid but lacks `telemetry:write`. |
| `413` | Batch has more than 1,000 events or the body is over 1 MB. |
| `422` | Request-level validation failed. Per-event failures do not use this code; they go in `results`. |
| `500` | Every event in the batch was rejected, so nothing was published. The body still lists each rejected event in `results`. |
| `429` | Internal queue is full. Includes `Retry-After`. |
| `503` | Kafka is unavailable. Retry the whole request with backoff. |

---

## 3. Endpoint summary

| Method | Path | Purpose | Auth | Success |
|--------|------|---------|------|---------|
| `POST` | `/v1/telemetry/batch` | Ingest a batch of events. The main ingest path. | `telemetry:write` | `202` |
| `POST` | `/v1/telemetry/event` | Ingest one event. Convenience wrapper around the batch endpoint. | `telemetry:write` | `202` |
| `GET` | `/health/live` | Liveness: the process is up. | None | `200` |
| `GET` | `/health/ready` | Readiness: the Kafka producer is connected. | None | `200` |
| `GET` | `/metrics` | Prometheus metrics for the service (NFR-09). | Protected (scope to be defined) | `200` |

---

## 4. Endpoints

### 4.1 `POST /v1/telemetry/batch`

**Role:** the primary ingest endpoint. Apps send events in batches. The collector validates each event, publishes the valid ones to Kafka, and returns a per-event result.

**Request**

```http
POST /v1/telemetry/batch
Authorization: Bearer <service-token>
Content-Type: application/json
```

```json
{
  "events": [
    {
      "schema_version": "1.0",
      "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d",
      "event_type": "log",
      "service": "payment-service",
      "environment": "prod",
      "timestamp": "2026-11-22T14:02:11.482Z",
      "severity": "ERROR",
      "labels": { "host": "payment-7d9f-x2", "region": "ap-south-1", "version": "2.14.3" },
      "payload": {
        "message": "db connection timeout after 5000ms",
        "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"
      }
    },
    {
      "schema_version": "1.0",
      "event_id": "0b6e3d52-1c7a-4f9e-a2d4-8e5b7c9f1a20",
      "event_type": "metric",
      "service": "payment-service",
      "environment": "prod",
      "timestamp": "2026-11-22T14:02:12.000Z",
      "labels": { "region": "ap-south-1" },
      "payload": {
        "name": "http_5xx_error_rate",
        "kind": "gauge",
        "value": 12.4,
        "unit": "percent"
      }
    }
  ]
}
```

Field rules for the envelope and payloads are in [event-schema §1–3](../documents/event-schema.md#1-telemetry-envelope).

**Response `202 Accepted`**

```json
{
  "accepted": 1,
  "rejected": 1,
  "results": [
    { "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d", "status": "accepted" },
    {
      "event_id": "0b6e3d52-1c7a-4f9e-a2d4-8e5b7c9f1a20",
      "status": "rejected",
      "error": {
        "code": "VALIDATION_FAILED",
        "message": "name must match [a-z0-9_]",
        "field": "payload.name"
      }
    }
  ]
}
```

`results` lists every `event_id` in the request. Rejected events are never published and are never silently dropped (NFR-04).

**Errors**

| Status | Body | When | Client action |
|--------|------|------|---------------|
| `400` | Problem | Malformed JSON | Fix the request. Do not retry. |
| `401` | Problem | Missing or invalid token | Get a new token, then retry. |
| `413` | Problem | Over 1,000 events or 1 MB | Split the batch. |
| `429` | Problem + `Retry-After` | Internal queue full | Wait `Retry-After`, then retry the whole batch. |
| `500` | Problem + `results` | Every event rejected; nothing published | Fix the events. Do not retry unchanged. |
| `503` | Problem | Kafka unavailable; nothing was published | Retry the whole batch with backoff. |

Example `503` (RFC 7807 shape per api-contracts §0.1; the `type` URI and `detail` text are illustrative):

```json
{
  "type": "https://opspilot.dev/errors/dependency-unavailable",
  "title": "Dependency unavailable",
  "status": 503,
  "detail": "Kafka producer is not connected",
  "instance": "/v1/telemetry/batch"
}
```

Idempotency: a retry of the same batch is safe. Events already stored are recognised by `event_id`.

### 4.2 `POST /v1/telemetry/event`

**Role:** ingest a single event. It is a convenience wrapper for senders that produce one event at a time. It has the same validation, the same status codes, and the same behaviour as §4.1.

**Request:** the envelope itself, not wrapped in `events`.

```http
POST /v1/telemetry/event
Authorization: Bearer <service-token>
Content-Type: application/json
```

```json
{
  "schema_version": "1.0",
  "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d",
  "event_type": "log",
  "service": "payment-service",
  "environment": "prod",
  "timestamp": "2026-11-22T14:02:11.482Z",
  "severity": "ERROR",
  "payload": { "message": "db connection timeout after 5000ms" }
}
```

**Response `202 Accepted`:** same shape as §4.1, with one entry in `results`.

```json
{
  "accepted": 1,
  "rejected": 0,
  "results": [
    { "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d", "status": "accepted" }
  ]
}
```

**Errors:** same as §4.1.

> Kept in v1 (decided).

### 4.3 `GET /health/live`

**Role:** liveness probe. Tells the orchestrator the process is running. It does not check dependencies.

**Response `200 OK`** when the process is serving requests. The contract defines the status code only; the body shape is not yet specified.

### 4.4 `GET /health/ready`

**Role:** readiness probe. Tells the load balancer or orchestrator whether this instance can accept traffic. It is `200` only when the Kafka producer is connected.

**Response `200 OK`** when the Kafka producer is connected.

**Response `503 Service Unavailable`** otherwise.

The contract defines the status codes only; the body shape is not yet specified.

### 4.5 `GET /metrics`

**Role:** Prometheus scrape endpoint (NFR-09) for the service's own application metrics.

**Auth:** protected. The caller must present a bearer token; the exact scope is still to be defined.

**Response `200 OK`:** Prometheus text format.

> Metric names are not yet defined in the contracts. They are added here when the code lands.

---

## 5. Validation rules (quick reference)

Full rules are in [event-schema §1.2](../documents/event-schema.md#12-validation). The collector rejects an event when:

- a required field is missing or has the wrong type;
- `schema_version` is not supported (only `1.0` today; error `UNSUPPORTED_SCHEMA_VERSION`);
- `event_id` is not a valid UUID;
- `timestamp` cannot be parsed, is more than **24 h in the future**, or is more than **7 days in the past** (both configurable);
- `service` or `environment` does not match its pattern;
- `labels` exceed 20 keys, 64-char keys, or 256-char values;
- a log event has no `severity`, or a severity is outside `DEBUG`, `INFO`, `WARN`, `ERROR`, `FATAL`;
- a log `message` is over 8 KB (truncated and flagged, not rejected);
- a metric `name` does not match `[a-z0-9_]{1,128}`, `kind` is not `gauge`, `counter`, or `histogram_bucket`, or `value` is `NaN` or infinite.

Error codes used in per-event results: `VALIDATION_FAILED`, `UNSUPPORTED_SCHEMA_VERSION`, `PAYLOAD_TOO_LARGE`, `PROCESSING_FAILED`, `STORAGE_FAILED` ([event-schema §6](../documents/event-schema.md#6-error-object)).

---

## 6. Kafka output

| Topic | Key | Value | Partitions |
|-------|-----|-------|------------|
| `opspilot.telemetry.v1` | `<service>/<environment>` | Telemetry envelope | 12 |
| `opspilot.telemetry.dlq.v1` | `event_id` | Original envelope + `error` object | 12 |

Keying by `<service>/<environment>` keeps one service's events in order, which the alert engine needs for window evaluation. Retention: 72 h for telemetry (defaults in [event-schema §4](../documents/event-schema.md#4-kafka-messages)).

---

## 7. Backpressure and failure behaviour

| Situation | Collector behaviour | NFR |
|-----------|--------------------|-----|
| Internal queue full | `429` + `Retry-After`. Nothing is dropped. | NFR-06 |
| Kafka unavailable | `503` for the whole request. Nothing is partly published. | NFR-04, NFR-05 |
| Kafka slow | Requests wait for the ack. The bounded queue fills, then `429`. | NFR-06 |
| ClickHouse unavailable | No effect on ingest. Events wait in Kafka; the writer pauses. | NFR-05 |
| Invalid event | Rejected in `results`. Not published. | NFR-04 |
| Processing failure after publish | Sent to the DLQ with an error object. | NFR-04 |

The service is stateless. It can be scaled out by running more replicas (NFR-03).

---

### 7.1 Engineering targets

- **Hot path:** profile under load with pprof. Keep allocations per event on the ingest path low, and track them with Go benchmarks.
- **Graceful shutdown:** on SIGTERM, stop accepting requests (`/health/ready` returns `503`), drain the bounded queue, flush the Kafka producer, then exit. No accepted event is lost (NFR-04).
- **Backpressure:** the queue size is a config value. `429` with `Retry-After` applies when it is full.

---

## 8. Configuration

Configuration comes from environment variables. Secrets are never stored in the repo (see [architecture §6](../documents/architecture.md#6-security-model)).

> Config keys are not yet defined in the design documents. They are listed here when the service is built.

Values the design already fixes:

| Setting | Value |
|---------|-------|
| HTTP port | `8080` |
| Max events per request | `1000` |
| Max body size | `1 MB` |
| Accepted future timestamp skew | `24 h` |
| Accepted past timestamp age | `7 days` |
| Kafka topics | `opspilot.telemetry.v1`, `opspilot.telemetry.dlq.v1` |

---

## 9. Stack

From [roadmap.md](../documents/roadmap.md#start-order-and-stack-per-service):

- Go, `net/http`
- franz-go (Kafka producer)
- clickhouse-go v2 (ClickHouse writer, second process)
- go-playground/validator (envelope validation)
- Prometheus client (metrics)
- Testcontainers for Go (integration tests)

---

## 10. Running locally

The whole stack runs with Docker Compose from the repo root (NFR-15), once `docker-compose.yml` is added:

```bash
docker compose up   # kafka, clickhouse, postgres, keycloak, collector, alert-engine, incident-api, investigation-agent
```

Check the service:

```bash
curl -i http://localhost:8080/health/ready
```

---

## 11. Tests

Per roadmap Week 2:

- **Unit:** validation of every rule in §5.
- **Integration (Testcontainers):** batch → Kafka → ClickHouse, including invalid events in `results` and DLQ routing.
- **Load:** a baseline run in Week 2. The 50k events/s benchmark (NFR-01, project milestone 1) runs in Week 4 and must record the result.

---

## 12. Done when

- A curl batch lands in ClickHouse.
- Invalid events come back in `results` with the right error codes.
- Health endpoints and the README run steps work.
- The 50k events/s benchmark is recorded on one machine, with backpressure and batching in place.

---

## 13. Decisions

- `POST /v1/telemetry/event` stays in v1.
- A batch where every event is rejected returns `500`, with per-event reasons in `results`.
- Ingest deduplicates on `event_id`. The `Idempotency-Key` header does not apply to ingest.
- `/metrics` is protected. Its scope is still to be defined.
