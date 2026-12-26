# Event Schema

Canonical format for telemetry (logs and metrics) and for alert events produced inside OpsPilot. Every service that reads or writes these events must follow this document. Changes are versioned (see [Versioning](#versioning)).

Covers functional requirements 1–4 (ingest, async processing, alert rules, alert engine) and NFR-02, NFR-07, NFR-11. Requirement numbers refer to the Functional requirements table in README.md.

---

## 1. Telemetry envelope

Every telemetry event sent to the collector uses this envelope.

```json
{
  "schema_version": "1.0",
  "event_id": "7f3c2a1e-9b4d-4e8a-8c1f-2d5e6a7b8c9d",
  "event_type": "log",
  "service": "payment-service",
  "environment": "prod",
  "timestamp": "2026-11-22T14:02:11.482Z",
  "severity": "ERROR",
  "labels": {
    "host": "payment-7d9f-x2",
    "region": "ap-south-1",
    "version": "2.14.3"
  },
  "payload": {
    "message": "db connection timeout after 5000ms",
    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"
  }
}
```

### 1.1 Field rules

| Field | Type | Required | Rule |
|-------|------|----------|------|
| `schema_version` | string | yes | Must be a supported version (`1.0` today). Unknown version → rejected. |
| `event_id` | UUID v4 string | yes | Client-generated. Used for deduplication (NFR-07). Must be unique per logical event. |
| `event_type` | enum | yes | `log` or `metric`. |
| `service` | string | yes | Lowercase, `[a-z0-9-]`, 1–63 chars. Must match the emitting service's registered name. |
| `environment` | string | yes | One of `dev`, `staging`, `prod`, or a custom value registered in config. Lowercase. |
| `timestamp` | RFC 3339 UTC string | yes | Time the event happened at the source. Millisecond precision. Stored as-is (NFR-11). |
| `severity` | enum | yes for `log` | `DEBUG`, `INFO`, `WARN`, `ERROR`, `FATAL`. Metrics may omit it. |
| `labels` | map<string,string> | no | Max 20 keys, key ≤ 64 chars, value ≤ 256 chars. Keys lowercase `[a-z0-9_]`. |
| `payload` | object | yes | Shape depends on `event_type` (see §2, §3). |

### 1.2 Validation

The collector rejects an event (whole event, not the batch) when:

- a required field is missing or has the wrong type;
- `timestamp` is not parseable, or is more than **24 h in the future** or **7 days in the past** (configurable);
- `service` or `environment` fails the pattern above;
- `labels` exceed the limits above;
- `event_id` is not a valid UUID.

Rejected events are returned to the caller with a per-event error (see [api-contracts.md](api-contracts.md#post-v1telemetrybatch)). They are never silently dropped (NFR-04).

---

## 2. Log event payload

```json
"payload": {
  "message": "string, required, max 8 KB",
  "trace_id": "string, optional, 32 hex chars",
  "span_id": "string, optional, 16 hex chars",
  "attributes": { "any": "string values, max 50 keys" }
}
```

| Field | Required | Notes |
|-------|----------|-------|
| `message` | yes | Truncated at 8 KB by the collector; truncation is flagged in `attributes._truncated = "true"`. |
| `trace_id` / `span_id` | no | Used for correlation by the investigation agent. |
| `attributes` | no | Free-form string key/values. Indexed by ClickHouse as a map. |

---

## 3. Metric event payload

```json
"payload": {
  "name": "http_5xx_error_rate",
  "kind": "gauge",
  "value": 12.4,
  "unit": "percent"
}
```

| Field | Required | Rule |
|-------|----------|------|
| `name` | yes | `[a-z0-9_]`, 1–128 chars. Convention: `<area>_<thing>_<unit>`. |
| `kind` | yes | `gauge`, `counter`, or `histogram_bucket`. |
| `value` | yes | Finite number. `NaN` and `Infinity` are rejected. |
| `unit` | no | Free text, e.g. `percent`, `ms`, `count`. |

Counters are sent as cumulative values; the alert engine computes rates over the evaluation window.

---

## 4. Kafka messages

| Topic | Key | Value | Producer | Consumer |
|-------|-----|-------|----------|----------|
| `opspilot.telemetry.v1` | `<service>/<environment>` | Telemetry envelope (§1) | collector | alert engine, ClickHouse writer |
| `opspilot.telemetry.dlq.v1` | `event_id` | Original envelope + `error` object (§6) | collector, ClickHouse writer, alert engine | ops tooling (manual replay) |
| `opspilot.alerts.v1` | `<rule_id>/<service>/<environment>` | Alert event (§5) | alert engine | incident API |

Partitioning by `<service>/<environment>` keeps events for one service in order, which the alert engine needs for window evaluation.

Topic defaults: 12 partitions, replication factor 3 in prod, retention 72 h for telemetry, 14 days for alerts.

---

## 5. Alert event

Emitted by the alert engine when a rule transitions state.

```json
{
  "schema_version": "1.0",
  "alert_id": "a1b2c3d4-0000-4000-8000-000000000001",
  "fingerprint": "sha256:9c1e...",
  "rule_id": "payment-error-rate",
  "state": "firing",
  "service": "payment-service",
  "environment": "prod",
  "severity": "critical",
  "started_at": "2026-11-22T14:02:00.000Z",
  "observed_at": "2026-11-22T14:05:00.000Z",
  "value": 35.2,
  "threshold": 10,
  "window": "5m",
  "labels": { "region": "ap-south-1" }
}
```

| Field | Rule |
|-------|------|
| `alert_id` | UUID v4, unique per emitted transition. |
| `fingerprint` | `sha256` of rule_id, service, environment and sorted labels. Same fingerprint = same ongoing issue. Used to avoid alert spam (requirement 4) and duplicate incidents (NFR-07). |
| `state` | `firing` or `resolved`. |
| `severity` | `info`, `warning`, `critical`. |
| `started_at` | When the condition first became true for this fingerprint. Unchanged while firing. |
| `observed_at` | When this transition was evaluated. |

The engine emits `firing` once on entry and `resolved` once on exit. It does not re-emit while the condition stays true.

---

## 6. Error object

Used in DLQ records and in per-event rejection responses.

```json
"error": {
  "code": "VALIDATION_FAILED",
  "message": "timestamp is more than 24h in the future",
  "field": "timestamp",
  "stage": "collector",
  "failed_at": "2026-11-22T14:02:12.000Z"
}
```

Codes: `VALIDATION_FAILED`, `UNSUPPORTED_SCHEMA_VERSION`, `PAYLOAD_TOO_LARGE`, `PROCESSING_FAILED`, `STORAGE_FAILED`.

---

## 7. Alert rule (stored definition)

Shape of a rule as stored and returned by the incident API (`/v1/alert-rules`). The alert engine loads these rules.

```yaml
id: payment-error-rate
name: payment-error-rate
service: payment-service
environment: prod
metric: http_5xx_error_rate
condition: greater_than        # greater_than | less_than | equals
threshold: 10
evaluation_window: 5m
severity: critical
enabled: true
```

Rules: `id` is slug-form, unique. `evaluation_window` is `1m`–`1h`. `threshold` is a finite number.

---

## 8. Versioning

- `schema_version` is `MAJOR.MINOR`.
- **Minor** (additive, optional fields): consumers must ignore unknown fields. No version bump needed for consumers already on the same major.
- **Major** (breaking change): new topic suffix (`.v2`) and parallel run during migration.
- Deprecated versions are supported for at least one release cycle.
