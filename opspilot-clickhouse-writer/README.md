# opspilot-clickhouse-writer

Reads telemetry from Kafka and stores it in ClickHouse. It is the storage side of the pipeline.

> Status: planning. This repo holds only this README. No code yet.

| | |
|---|---|
| **Role** | Kafka → ClickHouse storage worker |
| **Language** | Go |
| **Port** | `8084` (health and metrics only, no business API) |
| **State** | Stateless. Progress is stored as Kafka offsets. |
| **Consumer group** | `clickhouse-writer` (its own group, separate from the alert engine) |

Related docs: [architecture](../documents/architecture.md) (§3.1, §4.1), [event-schema](../documents/event-schema.md), [roadmap](../documents/roadmap.md).

---

## 1. What it does

1. Reads events from `opspilot.telemetry.v1`.
2. Groups them into batches of up to **10,000 rows** or **1 second**, whichever comes first.
3. Inserts each batch into ClickHouse:
   - `event_type = log` → table `logs`
   - `event_type = metric` → table `metrics`
4. Saves the Kafka offset **only after** the insert succeeds.
5. Sends any row that cannot be inserted to `opspilot.telemetry.dlq.v1`, with the reason.

---

## 2. Requirements

| ID | What it means for this service |
|----|-------------------------------|
| FR 1 | Telemetry is stored in ClickHouse after validation. |
| FR 2 | Storage runs async from Kafka. Bad rows go to the DLQ. Timestamps and metadata are kept. |
| NFR-01 | Keeps up with the 50k events/s target (benchmark in Week 4). |
| NFR-04 | No silent loss. Every row is either stored or in the DLQ. |
| NFR-05 | A ClickHouse outage pauses the writer. It must not crash or affect ingest. |
| NFR-07 | Replays do not create wrong data. Duplicates collapse on `event_id`. |
| NFR-09 | Exposes Prometheus metrics, JSON logs, and health endpoints. |
| NFR-11 | Stores `event_id`, `timestamp`, and labels exactly as received. |

---

## 3. Responsibilities

**Does:**

- Consume `opspilot.telemetry.v1` in its own consumer group.
- Batch, insert, and commit offsets.
- Send failed rows to the DLQ.
- Report consumer lag, batch size, insert latency, and DLQ count.

**Does not:**

- Accept HTTP traffic. That is `opspilot-collector`.
- Validate events against the schema. The collector already did that.
- Evaluate alerts. That is `opspilot-alert-engine`.
- Serve queries. The investigation agent reads ClickHouse directly with a read-only user.

---

## 4. Integration

| Direction | With | How |
|-----------|------|-----|
| In | `opspilot-collector` | Kafka topic `opspilot.telemetry.v1` (collector is the producer) |
| Out | ClickHouse | Batch insert into `logs` and `metrics` |
| Out | Kafka DLQ | Topic `opspilot.telemetry.dlq.v1`, key = `event_id`, value = event + error object |
| Read by | `opspilot-investigation-agent` | Agent queries ClickHouse with its own read-only user. The writer does not serve reads. |

The writer does not call the incident API or the alert engine. It depends only on Kafka and ClickHouse.

---

## 5. Tech stack

| Need | Choice |
|------|--------|
| Language and runtime | Go |
| Kafka consumer and producer | `franz-go` (consumer group, producer for DLQ) |
| ClickHouse | `clickhouse-go` v2 (native batch insert) |
| Metrics | Prometheus client |
| Tests | Go `testing`; Testcontainers for Go (Kafka and ClickHouse) |
| Image | Multi-stage Dockerfile, distroless base |

---

## 6. Implementation idea

Keep the loop simple. One goroutine reads, one buffer holds rows, and a flush writes them.

```
loop:
  records = poll Kafka (up to batch size)
  for each record:
    event = decode JSON
    if decode fails → DLQ, continue
    buffer.add(event)
  if buffer is full (10k) or 1 s has passed since first row:
    split buffer into logs rows and metrics rows
    insert both batches into ClickHouse
    if insert ok → commit Kafka offsets for this batch
    if insert fails for whole batch → retry with backoff (see §7)
    if insert fails for specific rows → DLQ those rows, insert the rest
```

**Key rules:**

- **Commit after insert, never before.** A crash replays the batch. That is safe because `logs` uses `ReplacingMergeTree` keyed on `event_id`.
- **Pause, don't drop.** If ClickHouse is down, stop polling and back off. Kafka holds the events.
- **Health:** `/health/ready` is `200` only when Kafka and ClickHouse are both connected.
- **Config** comes from environment variables. Proposed names:

| Variable | Default | Purpose |
|----------|---------|---------|
| `OPSPILOT_KAFKA_BROKERS` | — (required) | Broker list |
| `OPSPILOT_CLICKHOUSE_DSN` | — (required) | ClickHouse connection |
| `OPSPILOT_CONSUMER_GROUP` | `clickhouse-writer` | Consumer group |
| `OPSPILOT_BATCH_MAX_ROWS` | `10000` | Flush size |
| `OPSPILOT_BATCH_MAX_WAIT` | `1s` | Flush interval |

> These names are proposed. The design docs do not define config keys yet.

---

## 7. Failure behaviour

| Situation | What happens |
|-----------|--------------|
| ClickHouse down | Stop polling. Retry with backoff. Events wait in Kafka. Ingest is unaffected. |
| One row fails insert | Send that row to the DLQ with the error. Insert the rest. |
| Process crashes mid-batch | Restart replays from last committed offset. No wrong data (see §6). |
| Kafka down | Retry connection with backoff. Not ready until reconnected. |

---

## 8. Done when

- A batch sent to `opspilot.telemetry.v1` appears in ClickHouse `logs` and `metrics`.
- A row that cannot be inserted appears in `opspilot.telemetry.dlq.v1` with an error object.
- Killing the process during a batch and restarting gives no duplicate rows after merge.
- Stopping ClickHouse pauses the writer; starting it again drains the backlog.
- Throughput result recorded against the 50k events/s target.

---

## 9. Open questions

- Batch flush across two tables: one transaction or two inserts? (Two inserts is simpler; a row can be stored in one table but not the other on failure.)
- DLQ error object shape: confirm against [event-schema §6](../documents/event-schema.md#6-error-object).
