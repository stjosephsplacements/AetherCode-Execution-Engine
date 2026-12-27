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

### Related Alerts

Prometheus alert rules for dead-lettered messages (`PoisonMessages`) and persistent DLQ backlog (`DLQPoisonBacklog`) live in [`../monitoring/alerts.yml`](../monitoring/alerts.yml).
