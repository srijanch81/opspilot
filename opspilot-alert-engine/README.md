# opspilot-alert-engine

Watches the telemetry stream against alert rules. When a rule starts firing or recovers, it sends one alert event. It does not open incidents. The incident API does that.

> Status: planning. This repo holds only this README. No code yet.

| | |
|---|---|
| **Role** | Rule evaluation and alert transitions |
| **Language** | Go |
| **Port** | `8081` (status, health, metrics) |
| **State** | In memory. Rebuilt from Kafka on restart. |
| **Consumer group** | `alert-engine` |

Related docs: [architecture](../documents/architecture.md) (§2, §3.2), [event-schema](../documents/event-schema.md), [api-contracts](../documents/api-contracts.md), [roadmap](../documents/roadmap.md) (Week 3).

---

## 1. What it does

1. Reads telemetry from `opspilot.telemetry.v1`, in partition order.
2. Keeps a sliding time window per **fingerprint** (rule + service + environment + labels).
3. Checks each rule against its window.
4. When a rule goes from *not firing* to *firing*, or from *firing* to *resolved*, it sends **one** alert event to `opspilot.alerts.v1`.
5. Ongoing conditions send nothing. This prevents alert spam.

**Example rule** (from the incident API):

```yaml
name: payment-error-rate
service: payment-service
metric: http_5xx_error_rate
condition: greater_than
threshold: 10
evaluation_window: 5m
severity: critical
```

---

## 2. Requirements

| ID | What it means for this service |
|----|-------------------------------|
| FR 3 | Evaluates rules that are threshold + time window, enabled/disabled, scoped by service and environment. |
| FR 4 | Detects firing and recovery. Avoids alert spam for one ongoing issue. Records service and environment. |
| NFR-02 | 95% of accepted events are evaluated within 2 s of acceptance (p95 alert path). |
| NFR-03 | Can run as multiple instances. Partitions are split between them. |
| NFR-05 | Kafka or incident API blips must not crash the service. |
| NFR-07 | Replays do not emit duplicate alerts for the same transition. |
| NFR-09 | Exposes metrics, structured logs, health, and traces. |

---

## 3. Responsibilities

**Does:**

- Load rules from the incident API. Reload on `opspilot.rules.v1` changes and on a 60 s poll.
- Evaluate windows per fingerprint.
- Emit `firing` and `resolved` events only on state change.
- Expose `GET /v1/alert-engine/status`: rules loaded, active alerts, consumer lag.

**Does not:**

- Create, update, or close incidents. Only `opspilot-incident-api` does that (decision D9).
- Store telemetry. ClickHouse does that.
- Accept telemetry over HTTP. That is `opspilot-collector`.

---

## 4. Integration

| Direction | With | How |
|-----------|------|-----|
| In | `opspilot-collector` (via Kafka) | Topic `opspilot.telemetry.v1`, read in partition order |
| In | `opspilot-incident-api` | Topic `opspilot.rules.v1` for change notices. HTTP `GET` for the full rule list. |
| Out | `opspilot-incident-api` (via Kafka) | Topic `opspilot.alerts.v1`. Incident API consumes and opens or attaches incidents. |
| In | Operators | `GET /v1/alert-engine/status`, `/health/*`, `/metrics` |

---

## 5. Tech stack

| Need | Choice |
|------|--------|
| Language and runtime | Go |
| Kafka consumer and producer | `franz-go` (consumer group with one goroutine per partition, producer for alerts) |
| Metrics | Prometheus client |
| HTTP | Standard `net/http` |
| Tests | Go `testing`; Testcontainers for Go (Kafka) |
| Image | Multi-stage Dockerfile, distroless base |

---

## 6. Implementation idea

Think of it as three parts: **rules**, **windows**, and **state**.

```
on startup:
  load rules from incident API (HTTP GET)
  start consumer on opspilot.telemetry.v1 and opspilot.rules.v1

for each telemetry event (one goroutine per partition, in order):
  for each rule that matches the event's service and environment:
    fingerprint = hash(rule, service, environment, labels)
    window[fingerprint].add(event)
    value = window[fingerprint].evaluate(rule)
    new_state = value > threshold ? firing : not_firing
    if new_state != state[fingerprint]:
      state[fingerprint] = new_state
      publish alert event (firing or resolved) to opspilot.alerts.v1

on rules.v1 message or every 60 s:
  reload rules; drop windows for removed rules
```

**Key rules:**

- **Keep state in memory.** On restart, replay telemetry from Kafka to rebuild windows. Replay only as far back as the longest rule window.
- **Emit on change only.** Store the last state per fingerprint. Do not emit while it stays the same.
- **Stable alert identity.** Each alert carries an `alert_id` derived from the fingerprint and the firing time. The incident API uses it for idempotency.
- **Partition order** is what makes windows correct. The key `service/environment` on the telemetry topic keeps one service's events in order.

**Open question:** how far back to replay on restart (see §9).

---

## 7. Failure behaviour

| Situation | What happens |
|-----------|--------------|
| Incident API down | Rule reload fails. Keep the last good rules. Alerts still go to Kafka. |
| Kafka alerts topic down | Pause emitting. Keep state. Resume when Kafka returns. Do not drop transitions. |
| Process restart | Rebuild windows from Kafka. Compare with last state. Emit only real changes. |
| Telemetry lag grows | Alerts arrive late. Expose lag as a metric and in `/v1/alert-engine/status`. |

---

## 8. Done when

- A rule that crosses its threshold produces exactly one `firing` alert.
- Staying above threshold produces no further alerts.
- Dropping below threshold produces one `resolved` alert.
- Restarting the service produces no duplicate alerts for existing state.
- p95 from accept to alert event is under 2 s under the test load.

---

## 9. Open questions

- **Replay depth on restart:** the longest rule window (e.g. 5 min) or a fixed lookback? Longer is safer but slower to start.
- **Health path:** the roadmap says `/healthz`; the root README says `/health/live` and `/health/ready`. Pick one. This README uses `/health/*`.
- **Rule source of truth:** confirm that rules come only from the incident API, never from local files.
