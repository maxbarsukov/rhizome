# Observability

Every rhizome component emits the same three signal families:
**Prometheus metrics**, **OpenTelemetry traces**, and **structured
JSON logs**. This document is the catalogue: which metric measures
what, which traces span which operations, which alerts to wire up.

For operational tasks that *use* these signals (rolling upgrades,
incident response), see [`deployment.md`](deployment.md). For the
underlying transaction semantics that produce them, see
[`transactions.md`](transactions.md).

## Table of contents

1. [Signal model](#signals)
2. [Metric naming conventions](#naming)
3. [Data-plane metrics](#data-plane)
4. [Control-plane metrics](#control-plane)
5. [Metastore metrics](#metastore)
6. [Storage engine metrics](#storage)
7. [Grafana dashboards](#grafana)
8. [Distributed tracing](#tracing)
9. [Structured logging](#logging)
10. [Alert recipes](#alerts)
11. [SLO templates](#slo)

---

## 1. Signal model <a name="signals"></a>

| Signal | Transport | Cadence | Owner |
| :----- | :-------- | :------ | :---- |
| Prometheus metrics | HTTP `GET /metrics` on every process; Prometheus scrapes (pull) every 15 s by default. | Continuous | Operator (Prometheus) |
| OpenTelemetry traces | OTLP/gRPC export over port `4317` from every process. | Push, sampled | Operator (Tempo / Jaeger / vendor) |
| Logs | stdout / stderr in JSON; collected by Vector / Fluent Bit / your log shipper. | Push | Operator (Loki / ELK / vendor) |

All three signals are correlated by `trace_id` and `span_id` —
every log line written inside a traced request carries the
current trace context, so a single trace ID in Grafana resolves
to the matching log lines in Loki and the matching metric
exemplars in Prometheus.

## 2. Metric naming conventions <a name="naming"></a>

- All metrics emitted by Rust code use the `rhizome_` prefix.
- All metrics emitted by Kotlin code use either the `rhizome_`
  prefix (when they measure the same underlying property as a
  Rust counterpart) or a layer-specific prefix (`gateway_`,
  `orchestrator_`, `deadlock_slow_`).
- Latency metrics are histograms ending in `_seconds`. Buckets
  default to `[0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1,
  0.5, 1, 5]` unless the metric documents otherwise.
- Counters end in `_total`. Gauges have no suffix.
- Every metric carries the `node_id` label so a single Grafana
  query can scope to a node or aggregate across the cluster.

## 3. Data-plane metrics <a name="data-plane"></a>

### 3.1 Transactions

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `rhizome_active_transactions{state}` | Gauge | In-flight transactions, broken down by state: `active`, `prewriting`, `committing`, `commit_wait`. |
| `rhizome_commit_latency_seconds{isolation}` | Histogram | End-to-end commit time on the coordinator, from `CommitTx` start to client `ok`. Buckets `[0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 1]`. |
| `rhizome_commit_wait_duration_seconds` | Histogram | How long the coordinator spent in commit-wait. Buckets `[0.0001 … 0.25]`. The expected p50 is ≈ ε. |
| `rhizome_commit_total{isolation,outcome}` | Counter | Outcome breakdown: `ok`, `serializable_abort`, `write_conflict`, `tx_timeout`, `victim_of_deadlock`. |
| `rhizome_ssi_aborts_total{cause}` | Counter | SSI aborts by cause: `incoming_rw`, `outgoing_rw`, `commit_pivot`. |
| `rhizome_ssi_conflict_graph_size` | Gauge | Current edge count in the in-memory conflict graph. |
| `rhizome_truetime_epsilon_seconds{source}` | Gauge | TrueTime oracle's current half-width. Labels: `source = ntp / ptp / mock`. |
| `rhizome_idempotency_cache_hits_total` | Counter | Requests served from the idempotency cache instead of being re-applied. |
| `rhizome_lock_probe_outcomes_total{outcome}` | Counter | Lock-probe results: `acquired`, `conflict_waited`, `conflict_aborted`, `cleaned_orphan`. |

### 3.2 Raft

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `rhizome_raft_propose_total{group,outcome}` | Counter | Proposals submitted to each raft group; `outcome = applied / rejected / dropped / timed_out`. |
| `rhizome_raft_apply_latency_seconds{group}` | Histogram | Wall-clock time from proposal to local apply. |
| `rhizome_raft_log_size_bytes{group}` | Gauge | Current size of the raft log on disk. |
| `rhizome_raft_log_entries{group}` | Gauge | Current number of log entries (unsnapshotted). |
| `rhizome_raft_leader_changes_total{group}` | Counter | Leader transitions; rising rate ⇒ election storm. |
| `rhizome_raft_snapshot_age_seconds{group}` | Gauge | Age of the most recent snapshot. Should stay below 2 × `snapshot_interval`. |
| `rhizome_raft_term{group}` | Gauge | Current raft term; jumps under pre-vote churn. |
| `rhizome_raft_role{group,role}` | Gauge | One series per role (`leader = 1`, `follower / learner / witness = 0` on this node); makes Grafana topology panels trivial. |
| `rhizome_multi_raft_tick_lag_seconds` | Histogram | Scheduler debt — how long a tick deadline missed across all groups. The interesting tail. |

### 3.3 MVCC and storage

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `rhizome_mvcc_retained_versions{cf}` | Gauge | Number of historical versions currently retained per CF. |
| `rhizome_mvcc_prune_total{cf,outcome}` | Counter | Background prune passes: `pruned`, `held_for_reader`, `skipped`. |
| `rhizome_mvcc_oldest_retained_seconds` | Gauge | Age of the oldest version still in storage; cross-check against `retention_secs`. |
| `rhizome_soft_delete_tombstones` | Gauge | Soft-deleted rows awaiting hard-prune. |
| `rhizome_idempotency_entries` | Gauge | Cached idempotency tokens. |
| `rhizome_bulk_load_throughput_rows_per_second` | Gauge | Last bulk-load batch's measured throughput. |

### 3.4 Deadlock fast path

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `probe_dispatched_total{origin}` | Counter | CMH probes initiated by this node. `origin = wait_threshold` is the common label. |
| `probe_received_total` | Counter | CMH probes received from any peer. |
| `probe_dropped_dup_total` | Counter | Probes rejected by the dedup cache. |
| `probe_cycle_detected_total` | Counter | Probes that returned to the initiator with a confirmed cycle. |
| `probe_traffic_bytes_total{direction}` | Counter | Wire bytes spent on probes, in / out. |
| `rhizome_deadlock_fast_path_latency_seconds` | Histogram | Time from probe initiation to victim poison. |

## 4. Control-plane metrics <a name="control-plane"></a>

### 4.1 Gateway

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `gateway_request_duration_seconds{operation,outcome}` | Histogram | End-to-end gateway latency for each GraphQL operation; `outcome = ok / client_error / server_error`. |
| `gateway_request_total{operation,outcome}` | Counter | Same as above as a counter for rate queries. |
| `gateway_query_plan_cost{shape}` | Histogram | Cost estimate the CBO assigned to the chosen query plan; useful for spotting plan regressions. |
| `gateway_sticky_tx_routes_total{outcome}` | Counter | Sticky-router outcomes: `routed`, `rotated_on_leader_hint`, `wrong_node`. |
| `gateway_inflight_requests` | Gauge | Currently open GraphQL requests; back-pressure proxy. |

### 4.2 Orchestrator: deadlock slow path

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `deadlock_slow_ticks_total` | Counter | Tarjan ticks attempted. |
| `deadlock_slow_cycles_total` | Counter | Cycles found by the slow path. |
| `deadlock_slow_aborts_total{cause}` | Counter | Abort dispatches. `cause = unique` (fast path missed it), `cause = duplicate` (fast path already aborted; this is a no-op via idempotency). |
| `deadlock_slow_path_latency_seconds` | Histogram | Time from wait-graph snapshot to victim abort. |
| `deadlock_double_victims_total` | Counter | Cycles where the slow path picked a victim different from the fast path. Should stay below 5 % of `deadlock_slow_aborts_total{cause="duplicate"}` in healthy operation. |

### 4.3 Orchestrator: placement, schema, autonomy

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `placement_migrations_total{outcome}` | Counter | Shard moves: `started`, `completed`, `aborted`. |
| `placement_communities` | Gauge | Number of communities discovered by the last Leiden run. |
| `placement_optimisation_score` | Gauge | NSGA-II Pareto-front lead objective value at the latest tick. |
| `schema_versions_active` | Gauge | Number of schema versions currently in the migration DAG. |
| `schema_migration_total{outcome}` | Counter | `expand_started`, `backfilled`, `contract_completed`, `aborted`. |
| `forecast_load_predicted_qps_5m` | Gauge | TFT model's 5-minute-ahead QPS prediction. |
| `anomaly_detector_score` | Gauge | Latest anomaly score from the Isolation Forest + VAE ensemble. |

## 5. Metastore metrics <a name="metastore"></a>

The metastore raft group emits its own family. The `metastore`
group id is fixed (`0xFFFF_FFFF`) so dashboards can target it
directly:

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `rhizome_metastore_propose_total{outcome}` | Counter | Proposals submitted to the metastore. |
| `rhizome_metastore_propose_latency_seconds` | Histogram | Apply latency on the metastore leader. |
| `rhizome_metastore_applied_index` | Gauge | Last applied raft index. Should track `metastore_committed_index` closely. |
| `rhizome_metastore_committed_index` | Gauge | Last committed raft index. |
| `rhizome_metastore_leader_transitions_total` | Counter | Leader handovers; rising rate signals quorum trouble. |
| `rhizome_metastore_watchers_active` | Gauge | Active server-streamed `Watch` subscribers. |
| `rhizome_metastore_watch_lag_ms_max` | Gauge | Max observed lag between watch event published time and watcher receive time. Slow watchers manifest here. |
| `rhizome_metastore_lease_expirations_total{key}` | Counter | TTL expirations per lease key prefix (`/control/leader`, `/control/deadlock/aborts/*`). |
| `rhizome_metastore_membership_changes_total` | Counter | `AddMember` / `RemoveMember` proposals applied. |

## 6. Storage engine metrics <a name="storage"></a>

`bedrock` re-exports a subset of RocksDB's tickers and histograms.
Useful starting points:

| Metric | Type | Description |
| :----- | :--: | :---------- |
| `rocksdb_compactions_total{cf,level}` | Counter | Compactions per CF and per level. |
| `rocksdb_compaction_time_seconds{cf}` | Histogram | Wall-clock time spent compacting per CF. |
| `rocksdb_write_stall_seconds{reason}` | Counter | Time the write path stalled, by reason (`memtable_full`, `level0_files`, `pending_compaction`). |
| `rocksdb_block_cache_hit_total{kind}` | Counter | Block-cache hit rate; `kind = data, filter, index`. |
| `rocksdb_bloom_filter_useful_total{kind}` | Counter | Bloom filter rejection counters; the `kind = prefix` series is the one our edge column families touch on every traversal. |
| `rocksdb_pending_compaction_bytes` | Gauge | Backlog of bytes waiting for compaction; a steadily growing series means compaction can't keep up with writes. |
| `rocksdb_num_files_at_level{cf,level}` | Gauge | SST count per level — useful for spotting L0 build-up. |

## 7. Grafana dashboards <a name="grafana"></a>

Three dashboards are provisioned by the `deploy/grafana/` directory
and loaded automatically when the docker-compose stack comes up:

### 7.1 `Data plane`

The default landing dashboard. Panels:

- Request rate / error rate / latency p50 / p99 (RED) per
  GraphQL operation, broken down by node.
- Commit latency p50 / p95 / p99 by isolation level.
- Abort rate by cause (`serializable_abort`, `write_conflict`,
  `victim_of_deadlock`).
- Raft propose / apply latency per shard.
- Live in-flight transactions by state.
- HNSW recall (sampled) vs. KNN candidate-set size.

### 7.2 `Deadlock`

- Fast-path probe rate (sent / received / dropped / cycle-detected).
- Slow-path Tarjan tick rate and cycles found.
- Double-victim ratio (`deadlock_double_victims_total` /
  `deadlock_slow_aborts_total{cause="duplicate"}`).
- Latency split: fast-path vs slow-path detection-to-abort time.

### 7.3 `Metastore`

- Propose latency p99.
- Watcher lag heatmap (`rhizome_metastore_watch_lag_ms_max`).
- Leader transitions (counter increasing on every transition).
- Lease expirations per prefix.
- Apply / committed index — should track within a few entries.

Each dashboard is a single JSON file in `deploy/grafana/dashboards/`;
adapt as needed for in-house templating.

## 8. Distributed tracing <a name="tracing"></a>

Every gRPC method is OpenTelemetry-instrumented. The
`traceparent` header propagates through metadata; a single trace
in Tempo / Jaeger contains:

```
gateway              POST /graphql Begin+Mutation
└─ rhizome-node      Rhizome.BeginTx
└─ rhizome-node      Rhizome.CreateVertex
└─ rhizome-node      Rhizome.CommitTx
   ├─ rhizome-node   raft.Propose(prewrite)
   ├─ rhizome-node   raft.Apply
   ├─ rhizome-node   raft.Propose(primary commit)
   ├─ rhizome-node   raft.Apply
   └─ rhizome-node   commit-wait
```

Span attributes are namespaced by `rhizome.*`:

| Attribute | Where set | Value |
| :-------- | :-------- | :---- |
| `rhizome.tx_id` | every span inside a tx | `Long` |
| `rhizome.isolation` | `BeginTx` span | `READ_COMMITTED / SNAPSHOT / SERIALIZABLE` |
| `rhizome.shard` | every shard-scoped span | `Int` |
| `rhizome.raft.group` | raft spans | `String` |
| `rhizome.raft.index` | raft spans | `Long` |
| `rhizome.outcome` | terminal span | `ok / abort_serializable / abort_deadlock / …` |
| `rhizome.commit_ts.physical` | post-commit spans | `Long` |
| `rhizome.commit_wait_ms` | post-commit spans | `Long` |

Sampling defaults to **parent-based, 5 %** at the gateway, with
**always-on** for traces that observed any abort. Override per
operation via `RHIZOME_OTEL_SAMPLER` in the gateway config.

## 9. Structured logging <a name="logging"></a>

Every log line is a single JSON object on stdout:

```json
{
  "timestamp": "2026-05-12T14:30:45.123Z",
  "level": "INFO",
  "module": "transaxxxtion::manager",
  "trace_id": "a1b2c3d4e5f6…",
  "span_id":  "12345abcdef0",
  "tx_id":    "42",
  "shard_id": "0",
  "tenant_id":"acme",
  "message":  "transaction committed",
  "commit_ts": {"physical": 1700000123451, "logical": 0}
}
```

Conventions:

- **Timestamp** is RFC 3339 with millisecond precision.
- **Level** uses standard syslog severities; `WARN` is the alert
  threshold by default.
- **`trace_id` / `span_id`** are present on every line written
  inside a traced request — *including* logs emitted by background
  loops that picked up work from a request (e.g. orphan-lock
  cleanup propagates the trace of the request that left the
  orphan).
- **`module`** is the originating Rust module path (`crate::sub::mod`)
  or Kotlin package (`io.rhizome.gateway.graphql`).

Recommended shipping path:

```
rhizome-* (stdout JSON)
    -> Vector / Fluent Bit
        -> Loki         (search by label)
        -> S3           (long-term retention)
```

The Loki labels mirror the Prometheus labels (`node_id`,
`tenant_id`, `level`, `module`) so cross-correlation with the
metrics dashboards is one click.

## 10. Alert recipes <a name="alerts"></a>

A starter set. Tune the thresholds against your workload.

```yaml
groups:
  - name: rhizome-data-plane
    interval: 30s
    rules:
      - alert: CommitLatencyP99TooHigh
        expr: histogram_quantile(0.99,
                sum by (le) (rate(rhizome_commit_latency_seconds_bucket[5m])))
              > 0.1
        for: 5m
        annotations:
          summary: "p99 commit latency above 100 ms for 5 minutes"

      - alert: SerializableAbortRateHigh
        expr: rate(rhizome_ssi_aborts_total[5m]) > 50
        for: 10m
        annotations:
          summary: "SSI abort rate above 50/s; check for contention hot-spots"

      - alert: RaftElectionStorm
        expr: rate(rhizome_raft_leader_changes_total[5m]) > 0.2
        for: 5m
        annotations:
          summary: "Raft leader changing > 1/5min; quorum stability"

      - alert: TrueTimeEpsilonWide
        expr: max(rhizome_truetime_epsilon_seconds) > 0.05
        for: 5m
        annotations:
          summary: "TrueTime epsilon > 50 ms; clock-sync degraded"

      - alert: SnapshotAgeTooOld
        expr: max(rhizome_raft_snapshot_age_seconds) > 3600
        for: 10m
        annotations:
          summary: "Some raft group has no fresh snapshot for an hour"

  - name: rhizome-metastore
    interval: 30s
    rules:
      - alert: MetastoreWatcherLag
        expr: rhizome_metastore_watch_lag_ms_max > 1000
        for: 5m
        annotations:
          summary: "Metastore watcher lagging > 1 s; slow consumer"

      - alert: MetastoreLeaderTransitions
        expr: rate(rhizome_metastore_leader_transitions_total[15m]) > 0
        for: 15m
        annotations:
          summary: "Metastore changing leaders repeatedly"

      - alert: MetastoreApplyLag
        expr: rhizome_metastore_committed_index
              - rhizome_metastore_applied_index
              > 100
        for: 5m
        annotations:
          summary: "Metastore apply trails committed by > 100 entries"

  - name: rhizome-deadlock
    interval: 30s
    rules:
      - alert: DoubleVictimRatioHigh
        expr: rate(deadlock_double_victims_total[10m])
              / clamp_min(rate(deadlock_slow_aborts_total{cause="duplicate"}[10m]), 1)
              > 0.05
        for: 15m
        annotations:
          summary: "Double-victim ratio > 5%; fast / slow paths see drifted snapshots"
```

## 11. SLO templates <a name="slo"></a>

A baseline set of Service Level Objectives the data-plane signals
let you express directly:

| SLO | Indicator | Target | Window |
| :-- | :-------- | :----- | :----- |
| Availability | `rate(gateway_request_total{outcome="server_error"}[28d]) / rate(gateway_request_total[28d])` | < 0.1 % | 28 days |
| Read latency | `histogram_quantile(0.99, rate(gateway_request_duration_seconds_bucket{operation=~".*Query.*"}[5m]))` | < 50 ms | rolling 5 min |
| Commit latency (snapshot) | `histogram_quantile(0.99, rate(rhizome_commit_latency_seconds_bucket{isolation="SNAPSHOT"}[5m]))` | < 30 ms | rolling 5 min |
| Commit latency (serializable) | `histogram_quantile(0.99, rate(rhizome_commit_latency_seconds_bucket{isolation="SERIALIZABLE"}[5m]))` | < 50 ms | rolling 5 min |
| Deadlock detection | `histogram_quantile(0.95, rate(rhizome_deadlock_fast_path_latency_seconds_bucket[5m]))` | < 50 ms | rolling 5 min |
| Metastore freshness | `rhizome_metastore_watch_lag_ms_max` | < 200 ms | continuous |

The error budget for each SLO is `(1 - target) × window`. A
healthy cluster spends < 10 % of its budget per quarter.
