# opspilot-investigation-agent

Investigates an incident. It gathers evidence from logs, metrics, and deploys, then writes back a summary of likely causes. Every claim must point to evidence it actually retrieved. If the evidence is not there, it says so.

> Status: planning. This repo holds only this README. No code yet.

| | |
|---|---|
| **Role** | Bounded AI investigation of incidents |
| **Language** | Python |
| **Port** | `8083` |
| **State** | Stateless. Run state is stored in the incident API. |
| **Database access** | None. Reads ClickHouse through a read-only user only. |

Related docs: [architecture](../documents/architecture.md) (§2, §3.4, §5, §6), [api-contracts](../documents/api-contracts.md), [roadmap](../documents/roadmap.md) (risk: the agent is the least certain part).

---

## 1. What it does

1. Receives a request from the incident API to investigate one incident.
2. Loads the incident context.
3. Calls only the **four bounded tools** to collect evidence:
   - `search_logs`
   - `query_metrics`
   - `list_deploys`
   - `get_incident_context`
4. Builds **observations** (facts from the data) and **hypotheses** (possible causes, each citing evidence).
5. Returns the result to the incident API, which stores it. Humans review it in the incident view.

**Example output:**

```json
{
  "incident_id": "INC-1001",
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
      "evidence": ["Increased database timeout logs", "Increased payment API latency", "Recent deployment"]
    }
  ],
  "status": "investigation_completed"
}
```

---

## 2. Requirements

| ID | What it means for this service |
|----|-------------------------------|
| FR 7 | Uses only defined tools. No raw database access. Each tool has limits and timeouts. |
| FR 8 | Runs an investigation from an incident. Loads context, correlates logs, metrics, and deploys. Suggests causes with confidence. Separates observations from hypotheses. Says when evidence is missing. |
| FR 9 | Results are stored by the incident API. Runs can be on-demand or automatic. Humans review. |
| FR 10 | Supports the evaluation harness: replay a dataset of past incidents with known causes, measure accuracy and unsupported claims, catch regressions. |
| NFR-08 | Uses a narrow service token. No database credentials. |
| NFR-12 | Every root cause cites retrieved evidence. |
| NFR-13 | Reports `insufficient_evidence` when it cannot support a conclusion. |
| NFR-14 | AI evaluation tests are part of the test suite. |

---

## 3. Responsibilities

**Does:**

- Run one investigation at a time per request, within a budget.
- Serve the four tools over MCP (decision D10: the MCP server lives inside the agent).
- Track every tool result and give it a reference ID that hypotheses can cite.
- Return a structured result: summary, observations, hypotheses with confidence and evidence, status.

**Does not:**

- Store results. The incident API does that.
- Change incidents, alerts, rules, or telemetry.
- Connect to PostgreSQL.
- Read anything other than the four tools' data sources.

---

## 4. Integration

| Direction | With | How |
|-----------|------|-----|
| In | `opspilot-incident-api` | HTTP request to start a run (service token) |
| Out | `opspilot-incident-api` | Internal endpoints: load incident context, post result |
| Out | ClickHouse | Read-only user, tables `logs` and `metrics` only |
| Out | Deploy source | Read deploy history for `list_deploys`. Source to be decided (see §10). |
| In | MCP client | Tools exposed over MCP. Used by the agent's own loop. External MCP clients are P2. |

---

## 5. Tech stack

| Need | Choice |
|------|--------|
| Language | Python |
| Web endpoint for start requests | FastAPI (or similar) |
| Tool server | MCP Python SDK |
| Data models | Pydantic (result schema, tool inputs and outputs) |
| ClickHouse | `clickhouse-connect` with a read-only user |
| HTTP client | `httpx` (incident API, deploy source) |
| LLM | Claude API (suggested). Provider choice is open. |
| Tests | pytest; evaluation harness in `evals/` |
| Image | Multi-stage Dockerfile, slim Python base |

---

## 6. Implementation idea

Three parts: **tools**, **loop with budget**, and **evidence check**.

### 6.1 Tools

Each tool is small, typed, and capped:

| Tool | Input | Limit |
|------|-------|-------|
| `search_logs` | service, environment, time range, text or severity filter | row limit, time-range limit |
| `query_metrics` | service, environment, metric name, time range | series and point limits |
| `list_deploys` | service, environment, time range | count limit |
| `get_incident_context` | incident id | none beyond size |

Each call returns a list of results. Every result gets a reference ID (for example `ev-07`) that hypotheses can cite.

### 6.2 Loop with budget

```
start:
  load incident context (get_incident_context)
  budget = 20 tool calls, 120 s total

while budget left and no conclusion:
  ask LLM: what evidence do I need next? (given context so far)
  call one tool (with its own timeout)
  store result with ref ID
  count the call against the budget

when done:
  ask LLM to write observations and hypotheses
  check every hypothesis (see 6.3)
  post result to incident API
```

If the budget runs out before a conclusion, return `insufficient_evidence` with what was found.

### 6.3 Evidence check (the most important rule)

Before a hypothesis is accepted:

- It must list at least one ref ID that exists in the tool results.
- The cited result must support the claim (for example, a "timeout" hypothesis must cite logs that show timeouts).
- A hypothesis that fails this check is dropped.
- If no hypothesis survives, status is `insufficient_evidence`.

Do this check in code, not only in the prompt.

### 6.4 Observations vs hypotheses

- **Observations:** facts straight from tool results ("5xx rate rose from 1% to 35%").
- **Hypotheses:** possible causes, each with `confidence` (low, medium, high) and cited refs.

Keep these in separate fields in the output.

### 6.5 Result handling

- On success: post result to incident API, status `investigation_completed`.
- On insufficient evidence: post result, status `insufficient_evidence`.
- On error: post status `failed` with the reason. The incident API may allow a manual retry.

---

## 7. Failure behaviour

| Situation | What happens |
|-----------|--------------|
| ClickHouse slow or down | Tool call fails. Record it as evidence gap. Continue if possible. |
| Tool timeout | Count it against budget. Continue. |
| Budget exhausted | Stop. Return `insufficient_evidence`. |
| LLM API error | Retry with backoff. If still failing, return `failed`. |
| Agent crashes | No result posted. Incident API marks the run `failed` after 120 s. |

---

## 8. Done when

- A run for a real incident returns observations and hypotheses that cite refs.
- A hypothesis with no matching evidence is dropped by the code check, not left for the prompt to handle.
- A run with no useful data returns `insufficient_evidence`.
- The agent cannot make more than 20 tool calls or run past 120 s.
- The agent has no database credentials and cannot read tables other than `logs` and `metrics`.
- The evaluation harness runs on a dataset of 20 past incidents and reports accuracy and unsupported-claim rate.

---

## 9. Evaluation harness

- Dataset: 20 incidents with known causes, stored in `evals/datasets/`.
- Each case replays the tool results from a fixed snapshot, so runs are repeatable.
- Score: did the top hypothesis match the known cause; how many claims had no evidence.
- Run on every change to prompts or tools, to catch regressions.

---

## 10. Open questions

- **Deploy source for `list_deploys`:** the Kubernetes API, a deploy log, or CI records? The architecture doc refers to a §9 that does not exist; this needs a decision.
- **LLM provider and model:** not chosen. Affects cost and the 120 s budget.
- **Trigger:** on-demand only for P0, or automatic when an incident opens?
- **Tool scope for P0:** the roadmap suggests stubbing `list_deploys` with a fixture first if time is short.
