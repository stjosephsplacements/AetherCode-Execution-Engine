# Grafana Dashboards

Grafana dashboards for monitoring the AetherCode Execution Engine.

## `dlq-poison.json` — DLQ Poison Stream

Tracks the `ac:dlq:poison` Redis dead-letter stream, poison message churn, source stream backlogs, and `internal_error` verdict rates across both the Go engine (`job="aethercode-exec"`) and the Rust engine (`job="aethercode-exec-rs"`).

### Variables

| Variable | Type | Query / Values | Purpose |
|---|---|---|---|
| `datasource` | Datasource (`prometheus`) | Any Prometheus datasource | Selects the Prometheus instance scraping `/metrics` on port `6060` |
| `job` | Query (multi-value + All) | `label_values(ac_dlq_poison_stream_depth, job)` | Switches between `aethercode-exec` (Go), `aethercode-exec-rs` (Rust), or both |

### Import via Grafana UI

1. Open Grafana and go to **Dashboards → New → Import**.
2. Upload [`dlq-poison.json`](dlq-poison.json) (or paste its contents).
3. Select your Prometheus datasource when prompted and click **Import**.

### File-based Provisioning

Create a Grafana dashboard provider config (for example `/etc/grafana/provisioning/dashboards/aethercode.yaml`):

```yaml
apiVersion: 1

providers:
  - name: aethercode
    orgId: 1
    folder: AetherCode
    type: file
    disableDeletion: false
    editable: true
    options:
      path: /var/lib/grafana/dashboards/aethercode
```

Copy or mount [`dlq-poison.json`](dlq-poison.json) into `/var/lib/grafana/dashboards/aethercode/dlq-poison.json` (in Kubernetes, mount a ConfigMap created from `deploy/grafana/dlq-poison.json`).

### Panels & Queries

| Panel | Type | PromQL Query | Description |
|---|---|---|---|
| Current DLQ Poison Stream Depth | Stat | `max(ac_dlq_poison_stream_depth{job=~"$job"})` | Current `XLEN` of `ac:dlq:poison` (alerts orange at `>= 1`) |
| Dead-Letter Churn (1h) | Stat | `sum(increase(ac_poison_messages_total{job=~"$job"}[1h]))` | Total messages dead-lettered over the past hour |
| DLQ Poison Stream Depth Over Time | Time series | `max(ac_dlq_poison_stream_depth{job=~"$job"})` | `ac:dlq:poison` depth trend over the selected window |
| Dead-Letter Churn Rate (per minute) | Time series | `sum(rate(ac_poison_messages_total{job=~"$job"}[$__rate_interval])) * 60` | Rate of messages entering the dead-letter stream per minute |
| Source Streams Backlog | Time series | `max by (stream) (ac_queue_depth{job=~"$job"})` | Current queue depth per source stream (`ac:submissions:submit`, `ac:submissions:run`, `ac:submissions:bulk`) |
| Internal Error Verdict Rate | Time series | `(sum(rate(ac_jobs_processed_total{job=~"$job",verdict="internal_error"}[$__rate_interval])) or vector(0)) / (sum(rate(ac_jobs_processed_total{job=~"$job"}[$__rate_interval])) > 0)` | Share of processed jobs ending in `internal_error` (threshold line at 5%) |

### Reading the numbers

Depth and churn answer different questions, and only one of them is a page.

- **Churn** (`ac_poison_messages_total`) counts messages the reclaimer dead-lettered. A rise
  means poison is being produced right now: that is the alert (`DLQPoisonArrivals`).
- **Depth** (`ac_dlq_poison_stream_depth`) is the stream's `XLEN`. Nothing consumes it, so it
  never falls on its own, and a flat line is not a backlog being worked off. It is not
  unbounded either: both engines append with `XADD ... MAXLEN ~ 10000`, so once an incident
  passes about ten thousand entries the oldest are discarded as new ones arrive.
  `DLQPoisonRetained` fires only after a day without an inspection.

Inspecting and clearing:

```bash
# The newest entries first: XRANGE reads from the oldest, which on a long incident shows
# you entries from days ago. Each carries submission_id, source_stream and orig_msg_id,
# not the failure itself; the failure is in the worker log for that submission.
redis-cli XREVRANGE ac:dlq:poison + - COUNT 10
# After the incident is written up, drop the entries you have recorded.
redis-cli XDEL ac:dlq:poison <entry-id> [<entry-id> ...]
```

Shadow mode: a Rust instance started with `--shadow` dead-letters to `ac:dlq:poison:rust`,
not `ac:dlq:poison`, and reports that stream's depth under the same metric name. Both engines
export the same series without a stream label, so use the `job` selector to tell them apart
and read the instance before assuming which stream an alert is about.

### Related Alerts

Prometheus alert rules for dead-lettered messages (`PoisonMessages`, `DLQPoisonArrivals`) and
retained entries (`DLQPoisonRetained`) live in [`../monitoring/alerts.yml`](../monitoring/alerts.yml).
