# opspilot-collector

The HTTP front door of OpsPilot. Apps send logs and metrics here. The collector checks each event, publishes the valid ones to Kafka, and tells the sender exactly which events were accepted and which were rejected.

> Status: planning. This repo holds only this README. No code yet.

| | |
|---|---|
| **Role** | HTTP ingest, validation, publish to Kafka |
| **Language** | Go (`net/http`) |
| **Port** | `8080` |
| **State** | Stateless. Scale by adding replicas. |

Related docs: [architecture](../documents/architecture.md) (§2, §3.1, §5), [event-schema](../documents/event-schema.md), [api-contracts](../documents/api-contracts.md), [roadmap](../documents/roadmap.md) (Week 2).

---

## 1. What it does

1. **Authenticates** the sender with a service token (scope `telemetry:write`).
2. **Validates** each event. Bad events are rejected one by one and never published.
3. **Publishes** valid events to Kafka topic `opspilot.telemetry.v1`, keyed by `<service>/<environment>`.
4. **Returns `202` only after Kafka acknowledges the write.** Every event in the request appears in the response.
5. **Protects itself:** a bounded in-memory queue. When it is full, it returns `429` with `Retry-After`. Nothing is dropped.

Events that fail after publishing go to the DLQ topic `opspilot.telemetry.dlq.v1`.

---

## 2. Requirements

| ID | What it means for this service |
|----|-------------------------------|
| FR 1 | Accepts HTTP telemetry (logs and metrics). Rejects malformed events. Supports batches. Requires service, environment, time, and severity labels. |
| FR 2 | Hands off to Kafka asynchronously. Dead-letters bad events. Keeps timestamps and metadata. |
| NFR-01 | Sustains high ingest throughput (target 50k events/s on one machine). |
| NFR-03 | Scales horizontally by running more replicas. |
| NFR-04 | No silent loss. Accepted events are durably queued, or the failure is reported. |
| NFR-05 | Kafka or downstream blips return clear errors. They do not crash the service. |
| NFR-06 | Backpressure: bounded queue, `429` + `Retry-After` when full. |
| NFR-07 | `event_id` makes retries safe. Duplicates are not double-processed. |
| NFR-09 | Metrics, structured logs, health endpoints. |
| NFR-11 | Preserves `event_id`, timestamps, and labels as sent. |

---

## 3. Responsibilities

**Does:**

- Authenticate senders.
- Validate envelopes and payloads (rules below).
- Publish to Kafka and wait for the ack.
- Apply backpressure.
- Report health (`/health/live`, `/health/ready`) and metrics (`/metrics`).

**Does not:**

- Evaluate alerts. That is `opspilot-alert-engine`.
- Write to ClickHouse. That is `opspilot-clickhouse-writer`.
- Query logs or metrics. That is the investigation agent, through bounded tools.
- Manage incidents, teams, users, or rules. That is `opspilot-incident-api`.

---

## 4. Integration

| Direction | With | How |
|-----------|------|-----|
| In | Instrumented apps | HTTP `POST /v1/telemetry/batch` and `POST /v1/telemetry/event`, bearer token |
| Out | Kafka | Topic `opspilot.telemetry.v1` (main), `opspilot.telemetry.dlq.v1` (failures) |
| Depends on | `opspilot-incident-api` | Issues the service token (OAuth2 client credentials, scope `telemetry:write`, 1 h lifetime) |
| Read by | `opspilot-alert-engine` and `opspilot-clickhouse-writer` | Both consume `opspilot.telemetry.v1` in their own consumer groups |

---

## 5. Endpoints

| Method | Path | Purpose | Auth | Success |
|--------|------|---------|------|---------|
| `POST` | `/v1/telemetry/batch` | Main ingest. Up to 1,000 events, 1 MB. | `telemetry:write` | `202` |
| `POST` | `/v1/telemetry/event` | Single event. Same rules as batch. | `telemetry:write` | `202` |
| `GET` | `/health/live` | Process is up | None | `200` |
| `GET` | `/health/ready` | Kafka producer is connected | None | `200` / `503` |
| `GET` | `/metrics` | Prometheus metrics | Protected (scope to be defined) | `200` |

Request and response bodies are JSON. Request-level errors use RFC 7807 (`application/problem+json`). Per-event errors are listed in `results`.

**Example response (`202`):**

```json
{
  "accepted": 1,
  "rejected": 1,
  "results": [
    { "event_id": "7f3c2a1e-…", "status": "accepted" },
    { "event_id": "0b6e3d52-…", "status": "rejected",
      "error": { "code": "VALIDATION_FAILED", "message": "name must match [a-z0-9_]", "field": "payload.name" } }
  ]
}
```

Full examples: [api-contracts](../documents/api-contracts.md).

---

## 6. Validation rules

Full rules: [event-schema §1.2](../documents/event-schema.md#12-validation). The collector rejects an event when:

- A required field is missing or has the wrong type.
- `schema_version` is not `1.0`. Code: `UNSUPPORTED_SCHEMA_VERSION`.
- `event_id` is not a UUID.
- `timestamp` is unparseable, more than **24 h in the future**, or more than **7 days in the past**.
- `service` or `environment` does not match its pattern.
- `labels` have more than 20 keys, keys longer than 64 chars, or values longer than 256 chars.
- A log has no `severity`, or the severity is not `DEBUG`, `INFO`, `WARN`, `ERROR`, or `FATAL`.
- A metric `name` does not match `[a-z0-9_]{1,128}`, `kind` is not `gauge`, `counter`, or `histogram_bucket`, or `value` is `NaN` or infinite.

A log `message` over 8 KB is truncated and flagged, not rejected.

---

## 7. Status codes

| Code | When | Client action |
|------|------|---------------|
| `202` | Processed. Every accepted event is acked by Kafka. | None |
| `400` | Malformed JSON or headers | Fix request. Do not retry. |
| `401` | Missing or invalid token | Get new token, retry |
| `403` | Token lacks `telemetry:write` | Fix permissions |
| `413` | More than 1,000 events or over 1 MB | Split the batch |
| `422` | Request-level validation failed | Fix request |
| `429` | Queue full. Has `Retry-After`. | Wait, retry the whole batch |
| `500` | Every event rejected. Nothing published. | Fix events. Do not retry unchanged. |
| `503` | Kafka unavailable. Nothing published. | Retry with backoff |

---

## 8. Implementation idea

One request, step by step:

```
POST /v1/telemetry/batch
  1. check bearer token → 401 / 403 if bad
  2. read body (max 1 MB) → 413 if too big; parse JSON → 400 if malformed
  3. count events (max 1,000) → 413 if too many
  4. for each event:
       validate → on failure, add rejected entry to results
       on success, push into bounded queue
         queue full → stop, return 429 with Retry-After
  5. publisher workers send queued events to Kafka (acks=all)
  6. wait for Kafka ack for each event
       all acked   → 202, results list all accepted
       Kafka error → 503 (if none published) or per-event error
  7. return 202 with results for every event_id in the request
```

**Key rules:**

- **Ack before 202.** Never return `202` for an event Kafka has not confirmed.
- **Bounded queue.** It is the only place events wait. Its size is config. When full, return `429`. Do not buffer without limit.
- **Key by `service/environment`.** This keeps one service's events in order, which the alert engine needs.
- **Graceful shutdown (SIGTERM):** `/health/ready` returns `503`, drain the queue, flush the Kafka producer, then exit. No accepted event is lost.
- **Health:** `/health/ready` is `200` only when the Kafka producer is connected.

**Suggested tech:**

| Need | Choice |
|------|--------|
| HTTP | `net/http` |
| Kafka producer | `franz-go` |
| Validation | `go-playground/validator` for envelope; custom code for payload rules |
| Metrics | Prometheus client |
| Tests | Unit tests next to code; Testcontainers for Go for batch → Kafka and DLQ |
| Image | Multi-stage Dockerfile, distroless base |

---

## 9. Failure behaviour

| Situation | What happens |
|-----------|--------------|
| Queue full | `429` + `Retry-After`. Nothing dropped. |
| Kafka unavailable | `503` for the whole request. Nothing partly published. |
| Kafka slow | Requests wait for ack. Queue fills. Then `429`. |
| Invalid event | Rejected in `results`. Not published. |
| Failure after publish | Sent to DLQ with error object. |
| ClickHouse down | No effect on ingest. Events wait in Kafka. |

---

## 10. Done when

- A `curl` batch appears in ClickHouse.
- Invalid events come back in `results` with the right error codes.
- Health endpoints work.
- The 50k events/s benchmark is recorded, with backpressure and batching in place.

---

## 11. Open questions

- `/metrics` scope: not defined yet.
- Config key names: not defined in design docs. Proposed names are added when the code lands.
- Metric names: added to the contracts when the code lands.

---

## 12. Repository layout

Current tree. Only folders that exist today are listed.

```
opspilot-collector/
├── cmd/
│   └── collector/
│       └── main.go          # Binary entry point
├── deployer/
│   └── Dockerfile           # Container image build
├── internals/
│   └── config/              # Service configuration
├── go.mod                   # Go module definition
└── README.md                # Design and requirements
```

| Path | Sole responsibility | Contents | Status |
|------|---------------------|----------|--------|
| `cmd/collector/` | Start the process: load config, wire dependencies, run the HTTP server, handle SIGTERM. Holds no business logic. | `main.go`: `package main` with an empty `main()` | Stub |
| `deployer/` | Build the deployable image. Holds only packaging files, no Go code. | `Dockerfile` | Empty |
| `internals/config/` | Define and load service configuration (Kafka brokers, topic names, queue size, limits, token settings). | No files | Empty folder |
| `go.mod` | Declare the module path and Go version (`1.26.5`). | Module `github.com/srijanch0810/opspilot/opspilot-collector` | Present |
| `README.md` | Hold the design, requirements, and this layout. | Design document | Present |

**Note:** `internals/` is not the Go-standard name. Rename to `internal/` before adding more packages, so the compiler blocks imports from other modules.
