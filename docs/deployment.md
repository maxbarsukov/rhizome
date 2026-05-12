# Deployment

This document covers running rhizome in production: topology,
networking, PKI, sizing, configuration, and the routine operational
tasks (rolling upgrades, backup, restore, scale-out). For the
fastest possible "kick the tyres" path see the
[README quick-start](../README.md#getting-started); this document is
the full reference.

## Table of contents

1. [Reference topology](#topology)
2. [Networking and ports](#networking)
3. [Mutual TLS and the cluster CA](#pki)
4. [Sizing recommendations](#sizing)
5. [Configuration surface](#config)
6. [Docker Compose deployment](#compose)
7. [Kubernetes deployment](#k8s)
8. [Multi-region](#multi-region)
9. [Operational tasks](#ops)
   1. [Rolling upgrade](#rolling)
   2. [Adding a data node](#add-node)
   3. [Replacing a failed node](#replace-node)
   4. [Resizing the metastore quorum](#metastore-resize)
   5. [Backup and point-in-time restore](#backup)
   6. [Time-skew incident response](#time-skew)
10. [Capacity planning](#capacity)
11. [Health checks and readiness](#health)

---

## 1. Reference topology <a name="topology"></a>

A production cluster has four kinds of process; the metastore is
**not** one of them — it is a raft group inside `rhizome-node`.

| Role | Process | Count | Default placement |
| :--- | :------ | :---: | :---------------- |
| Data node | `rhizome-node` | ≥ 3 | One per machine; the first three carry the metastore voter as well. |
| Gateway | `rhizome-gateway` (Kotlin) | ≥ 2 | Behind an L4 load balancer (TLS-terminated, then mTLS to the cluster). |
| Orchestrator | `rhizome-orchestrator` (Kotlin) | 2 | Leader-elected via metastore lease; followers stay warm. |
| Observability stack | Prometheus + Grafana + OpenTelemetry Collector | 1 each | Co-located on a separate VM or per-cluster managed service. |

The smallest production-grade deployment is **3 data nodes + 2
gateways + 2 orchestrators**. The three data nodes carry the
metastore quorum by default; nodes 4, 5, … are pure storage tier.

For a single-region cluster:

```
     +-----------------+    +-----------------+
     | rhizome-gateway |    | rhizome-gateway |
     |    (Kotlin)     |    |    (Kotlin)     |
     +--------+--------+    +--------+--------+
              |                      |
              |     L4 load balancer (mTLS pass-through)
              |                      |
              v                      v
     +-----------------+    +-----------------+    +-----------------+
     |  rhizome-node   |    |  rhizome-node   |    |  rhizome-node   |
     | (Rust + raft)   |<-->| (Rust + raft)   |<-->| (Rust + raft)   |
     |  shards 0..k    |    |  shards k+1..2k |    |  shards 2k+1..  |
     |  metastore-1    |    |  metastore-2    |    |  metastore-3    |
     +--------+--------+    +--------+--------+    +--------+--------+
              ^                      ^                      ^
              |                      |                      |
              +----------------------+----------------------+
                                     |
                            +-----------------+
                            | orchestrator x2 |
                            |    (Kotlin)     |
                            +-----------------+
```

## 2. Networking and ports <a name="networking"></a>

Every process listens on a small set of well-known ports. All
traffic is mTLS unless explicitly noted.

| Port | Direction | Process | Purpose |
| :--- | :-------- | :------ | :------ |
| `7001` | inbound | `rhizome-node` | Public `Rhizome` gRPC. Gateways and external clients connect here. |
| `7002` | inbound | `rhizome-node` | Public `ControlService` gRPC. Orchestrator and `rhizome-ctl`. |
| `7003` | inbound | `rhizome-node` | `/ready`, `/health`, `/metrics`. Plain HTTP — explicitly excluded from mTLS so liveness probes work without certificates. |
| `7780` | inbound | `rhizome-node` (metastore voters only) | `MetastoreService` gRPC. |
| `7791` | inbound | `rhizome-node` | Shared raft transport. Multiplexes shard raft groups *and* the metastore raft group through `MultiRaftManager`. |
| `8081` | inbound | `rhizome-gateway` | GraphQL endpoint (HTTPS, JWT-authenticated). |
| `8082` | inbound | `rhizome-gateway` | `/ready`, `/health`, `/metrics`. Plain HTTP. |
| `8080` | inbound | `rhizome-orchestrator` | HTTP admin API + `/metrics` + `/ready` + `/health`. mTLS on the admin paths; the liveness paths are intentionally plain HTTP. |
| `9090` | outbound | every process | Prometheus scrape (pull). |
| `4317` | outbound | every process | OTLP/gRPC trace export. |

Notes:

- The shared raft transport (`:7791`) carries both shard replication
  and metastore replication. The traffic is demultiplexed by group
  id inside `MultiRaftManager`.
- Liveness paths (`:7003`, `:8082`/`health`, `:8080`/`health`)
  are deliberately plain HTTP so Kubernetes probes and conventional
  load-balancer health checks work without distributing
  certificates.
- Firewalls between data centres should allow `:7001`, `:7002`,
  `:7780`, `:7791`. Inside a single data centre, every node-to-node
  port can be open.

## 3. Mutual TLS and the cluster CA <a name="pki"></a>

Every internal gRPC connection — node↔node raft, gateway↔node,
orchestrator↔node, gateway↔metastore — uses mutual TLS with X.509
certificates signed by a single cluster CA.

### Certificate layout

```
cluster CA              (root, kept offline; rotates rarely)
  |
  +-- intermediate CA   (optional; lives on the bastion or in HSM)
        |
        +-- leaf certificate per service instance
              CN: <service-dns-name>          (e.g. node1.rhizome.svc)
              SAN: every alias the service is reachable as
              EKU: serverAuth + clientAuth
              KeyUsage: digitalSignature + keyEncipherment
```

The leaf's CN must match the connecting endpoint's DNS name (or the
docker service hostname in compose deployments). The mTLS handshake
verifies both directions: the client's certificate is checked
against the CA, and its CN is allow-listed by role.

### Generating a development PKI

For development and CI, generate a self-contained CA + leaves in
one shot:

```bash
./deploy/scripts/gen-test-pki.sh
```

Output goes to `deploy/tls/`:

```
deploy/tls/
  ca.crt          ca.key
  metastore1.crt  metastore1.key
  metastore2.crt  metastore2.key
  metastore3.crt  metastore3.key
  node1.crt       node1.key
  node2.crt       node2.key
  node3.crt       node3.key
  gateway.crt     gateway.key
  orchestrator.crt orchestrator.key
```

`docker compose up` mounts the directory into every container at
`/tls/`; the production stack uses the same conventions over an
operator-managed CA.

### Rotation

- **Leaves** rotate every 30 days by default. Each process picks
  up the new material on `SIGHUP` (or when the file `mtime`
  advances, if file-watch is enabled in config). Existing
  connections continue on the old material; new connections use
  the new material.
- **Intermediate CA** rotates yearly. New leaves are signed by the
  new intermediate; trust bundles on every process must include
  both old and new intermediates during the transition.
- **Root CA** rotates every 5-10 years. Treat as a coordinated
  cluster-wide event — pre-distribute the new root before any
  signing happens against it.

A typical rotation script is included as
`deploy/scripts/rotate-pki.sh.example`; adapt to your secret store
(HashiCorp Vault, AWS KMS, on-disk CA, …).

### Emergency: disabling mTLS

In a development or smoke-test setup you can disable mTLS:

```yaml
environment:
  RHIZOME_INSECURE: "true"
```

This is **not safe for production** and is intentionally noisy on
startup (every process logs a `WARN` line). The flag exists so
production-issue triage can capture a packet trace without
fighting certificates.

## 4. Sizing recommendations <a name="sizing"></a>

A starting point for capacity planning; tune from these numbers
against your workload.

| Component | CPU | RAM | Disk | Network |
| :-------- | :-: | :-: | :--- | :------ |
| `rhizome-node` (storage tier) | 8 cores | 32 GiB | 500 GiB NVMe + WAL space (≈ 20 % of data size) | 10 GbE |
| `rhizome-node` (metastore voter) | Same as above; the metastore raft load is small (≤ 1 % of node CPU on typical workloads) | | | |
| `rhizome-gateway` | 4 cores | 8 GiB | ephemeral; 10 GiB for logs | 10 GbE |
| `rhizome-orchestrator` | 4 cores | 16 GiB | ephemeral | 1 GbE |
| Prometheus | 2 cores | 8 GiB | 200 GiB (15-day retention) | 1 GbE |
| Grafana | 1 core | 2 GiB | 5 GiB | 1 GbE |

Recommendations:

- **RocksDB on NVMe.** SSD is acceptable for read-heavy workloads;
  spinning disks are not. The graph-aware compaction policy is
  optimised for low IOPS-amplification, but write amplification
  still benefits from NVMe.
- **Disable swap and transparent huge pages.** Both are well-known
  causes of latency spikes on LSM stores.
- **`fs.file-max` and `nofile` ulimit.** Set both to `1048576` or
  higher. RocksDB opens many SST files; OpenJDK and tonic both
  have generous fd budgets.
- **`vm.max_map_count`.** Set to `1048576`; some RocksDB
  configurations memory-map a substantial number of SSTs.
- **Clock sync.** Run `chrony` against multiple stratum-2 sources
  by default; for `PtpTrueTime`, run `ptp4l` + `phc2sys` against a
  grand-master clock with hardware time-stamping on the NIC.

## 5. Configuration surface <a name="config"></a>

Each process reads configuration from three layers (later overrides
earlier): TOML file → environment variables → command-line flags.

### `rhizome-node`

```toml
# config/node.toml
id          = 1
listen      = "0.0.0.0:7001"
admin       = "0.0.0.0:7002"
health      = "0.0.0.0:7003"
data_dir    = "/var/lib/rhizome/node1"

[metastore]
member       = true
peers        = "1@node1:7791,2@node2:7791,3@node3:7791"  # bootstrap (member only)
seeds        = ["node1:7780", "node2:7780", "node3:7780"] # client side
grpc_addr    = "0.0.0.0:7780"

[raft]
addr            = "0.0.0.0:7791"
heartbeat_ms    = 100
election_min_ms = 800
election_max_ms = 1200
log_dir         = "/var/lib/rhizome/raft/node1"

[truetime]
source      = "ntp"        # ntp | ptp | mock
epsilon_ms  = 7
ptp_device  = "/dev/ptp0"  # only used when source = "ptp"

[idempotency]
ttl_ms = 86400000          # 24 h default

[mvcc]
retention_secs = 604800    # 7 days default

[tls]
ca_path   = "/tls/ca.crt"
cert_path = "/tls/node1.crt"
key_path  = "/tls/node1.key"
insecure  = false
```

Environment-variable equivalents follow the prefix
`RHIZOME_` + the upper-cased key path: `RHIZOME_LISTEN`,
`RHIZOME_METASTORE_MEMBER`, `RHIZOME_TRUETIME_SOURCE`, etc.

Command-line flags use the same key as the TOML, with `--` prefix
and dot-to-hyphen substitution: `--metastore-member=true`,
`--truetime-source=ptp`.

### `rhizome-gateway`

```toml
# config/gateway.toml
listen          = "0.0.0.0:8081"
health          = "0.0.0.0:8082"
metastore.seeds = ["node1:7780", "node2:7780", "node3:7780"]

[tls]
ca_path   = "/tls/ca.crt"
cert_path = "/tls/gateway.crt"
key_path  = "/tls/gateway.key"

[auth]
jwt_secret = "..."          # symmetric secret OR
jwks_url   = "https://..."  # public-key JWKS endpoint

[query]
max_traverse_depth = 8
max_page_size      = 1000
cbo.cache_size     = 65536
```

### `rhizome-orchestrator`

```toml
# config/orchestrator.toml
http            = "0.0.0.0:8080"
metastore.seeds = ["node1:7780", "node2:7780", "node3:7780"]

[lease]
ttl_ms             = 3000
renew_interval_ms  = 1000

[deadlock]
report_tick_ms     = 200
cycle_scan_tick_ms = 200
abort_cooldown_ms  = 5000

[placement]
tick_min  = 5
algorithm = "leiden"        # leiden | round-robin

[forecasting]
enabled   = true
model_uri = "s3://.../tft-v3.onnx"
```

## 6. Docker Compose deployment <a name="compose"></a>

The `deploy/docker-compose.yml` file in the repository is the
canonical reference. The stack includes:

- 3 `rhizome-node` containers (first three are metastore voters)
- 2 `rhizome-gateway` containers
- 2 `rhizome-orchestrator` containers
- 1 Prometheus + 1 Grafana

Bring it up with a development PKI:

```bash
./deploy/scripts/gen-test-pki.sh
docker compose -f deploy/docker-compose.yml up -d --wait
```

The `--wait` flag blocks until every container reports healthy
via its readiness endpoint. The default workload is sized for a
developer laptop — a real production deployment uses the same
images on the sizing budget in [§4](#sizing).

Tear down with `down -v` (also removes volumes):

```bash
docker compose -f deploy/docker-compose.yml down -v
```

## 7. Kubernetes deployment <a name="k8s"></a>

A reference Helm chart and a Kubernetes operator (CRDs `Rhizome`,
`RhizomeShard`, `RhizomeTenant`) are on the
[v0.7 roadmap](roadmap.md#v07). Until then, a Kubernetes
deployment is built from plain YAML manifests that capture:

- One `StatefulSet` for `rhizome-node` (with `volumeClaimTemplates`
  for the RocksDB data dir).
- One `Deployment` for `rhizome-gateway`.
- One `Deployment` for `rhizome-orchestrator`.
- `Services` and `ServiceMonitors` matching the ports in [§2](#networking).
- A `cert-manager`-issued `Certificate` per service, plus the
  cluster `Issuer`.
- `HorizontalPodAutoscaler` for the gateway (CPU + custom metric
  `gateway_request_duration_seconds`).

The data-tier `StatefulSet` is **not** auto-scaled; adding a data
node is a deliberate operation that goes through the metastore
(see [§9.2](#add-node)).

A reference set of manifests is in
[`deploy/k8s/`](https://github.com/maxbarsukov/rhizome/tree/main/deploy/k8s)
once added; until then the docker-compose stack in
[`deploy/docker-compose.yml`](https://github.com/maxbarsukov/rhizome/blob/main/deploy/docker-compose.yml)
is the canonical reference for the wiring between services.

## 8. Multi-region <a name="multi-region"></a>

Geographic replication is handled at the raft layer through
**witness voters** — additional voters in remote regions that
carry quorum but no log entries. The pattern:

```
  Region A (primary, low-latency writes)         Region B (DR)
  +-------+  +-------+  +-------+                +-------+  +-------+
  | node1 |  | node2 |  | node3 |                | wit-1 |  | wit-2 |
  +-------+  +-------+  +-------+                +-------+  +-------+
       \________|________/                             \____/
              raft quorum
                  |
                  |   replicated reads (bounded staleness)
                  v
                                                 reader-only follower
                                                  in Region B for
                                                  geo-local reads
```

The witness configuration is per-shard and per-tenant; the
orchestrator's placement loop respects pinning rules in the
schema (`@placement(regions: ["us-east-1", "eu-west-1"])`).

mTLS works across regions unchanged — the leaf certificate covers
every alias the service is reachable as.

## 9. Operational tasks <a name="ops"></a>

### 9.1 Rolling upgrade <a name="rolling"></a>

For a minor version bump (e.g. `v0.3.0 → v0.3.1`):

```bash
# 1. Drain the first replica.
rhizome-ctl node drain node1 --timeout 60s

# 2. Replace the image.
docker compose up -d node1

# 3. Wait for the readiness probe.
curl -fsS http://node1:7003/ready

# 4. Move on to node2, node3, …
```

The `drain` command flips the readiness flag (gateways stop
routing new requests), rejects new transaction begins
(`BeginTx → Unavailable("draining")`), waits for in-flight
transactions to finish (with a timeout), and then transfers any
shard leaderships away from the node.

For a metastore voter, draining additionally transfers the
metastore raft leadership before the process exits.

### 9.2 Adding a data node <a name="add-node"></a>

```bash
# 1. Provision the host; install the binary; lay down certificates.
# 2. Start `rhizome-node` with metastore.member = false and a
#    seed list pointing at existing nodes.
docker compose -f deploy/docker-compose.yml --profile expand up -d node4

# 3. Register it via the orchestrator.
rhizome-ctl node add --id 4 --addr node4:7001
```

The orchestrator's placement loop will start routing new shards
to the new node and (on subsequent ticks) migrating existing
shards if Leiden community detection suggests it.

### 9.3 Replacing a failed node <a name="replace-node"></a>

For a data-only node (no metastore replica):

```bash
rhizome-ctl node remove --id 7
# raft removes node 7 from every shard group; the orchestrator
# re-replicates the affected shards onto another node.
```

For a metastore voter, the operation is two steps:

```bash
# Step 1: drop the dead voter from the metastore quorum.
rhizome-ctl metastore remove-member --id 7

# Step 2: drop it from the data plane.
rhizome-ctl node remove --id 7
```

Step 1 first ensures the metastore quorum continues to function
on the remaining voters. Step 2 follows the data-only path.

### 9.4 Resizing the metastore quorum <a name="metastore-resize"></a>

To go from 3 voters to 5 (for additional regional coverage):

```bash
rhizome-ctl metastore add-member --id 8 --raft-addr node8:7791 --grpc-addr node8:7780
rhizome-ctl metastore add-member --id 9 --raft-addr node9:7791 --grpc-addr node9:7780
```

Each call submits an `AddMember` proposal that goes through joint
consensus. The metastore stays available throughout; no client
restart is needed because clients watch `/meta/members` and pick
up the new endpoints automatically.

See [ADR-008](adr/008-metastore-bootstrap.md) for the membership
evolution rules.

### 9.5 Backup and point-in-time restore <a name="backup"></a>

Backups are taken from the leader of each raft group as a
combination of (a) the latest RocksDB checkpoint and (b) the raft
log from that checkpoint to a chosen HLC.

```bash
# Full snapshot of the cluster at the current consistent point.
rhizome-ctl backup create \
  --target s3://rhizome-backup/2026-05-12 \
  --consistent-as-of now

# Restore into a fresh cluster.
rhizome-ctl backup restore \
  --source s3://rhizome-backup/2026-05-12 \
  --as-of  "2026-05-12T14:30:00Z"
```

The restore is a *new* cluster; restoring into an existing
cluster is intentionally not supported, because mixing the
restored log with concurrent writes would violate
linearisability.

### 9.6 Time-skew incident response <a name="time-skew"></a>

Symptom: `rhizome_commit_wait_duration_seconds` climbs above its
normal range; `rhizome_truetime_epsilon_ms` widens.

Possible causes:

1. **NTP service degraded.** Check `chronyc tracking`; restart
   `chronyd` if it lost its sources.
2. **Local clock jumped.** A virtualisation host can suspend a VM
   long enough for the guest clock to fall behind. The
   `chronyd` slew should catch up; if not, the node should be
   drained and rejoined.
3. **PTP grand-master lost.** Fall back to NTP by switching
   `truetime.source = "ntp"` and bouncing the affected nodes.

While `ε` is wide, commit latencies are elevated by exactly
`Δε / 2`. The system is correct; it is slower. Do not disable
commit-wait.

## 10. Capacity planning <a name="capacity"></a>

A rough planning rule, valid for graph-shaped workloads with
random-access traversal patterns:

- **Bytes per vertex on disk:** ~256 B for a small property bag +
  ~64 B for the in-edge mirror entry, per edge.
- **Vertices a node can hold:** ~50 M vertices per 100 GiB of disk
  (a 500-GiB NVMe holds ~250 M before compaction overhead).
- **Throughput ceiling per node:** ~10 k point reads / second,
  ~3 k commit-bound writes / second, on the laptop-class hardware
  in the bench table.

For server-class hardware (32-core EPYC, 256 GiB, NVMe), expect
those numbers to roughly 5-10×.

The cluster scales linearly with shard count up to the point
where the metastore raft load becomes a bottleneck — well above
1000 shards on a 3-voter metastore quorum.

## 11. Health checks and readiness <a name="health"></a>

Three endpoints on every process, all over plain HTTP:

| Endpoint | Status code | Meaning |
| :------- | :---------: | :------ |
| `/health` | `200` always | Process is alive (response handler responds). |
| `/ready` | `200` | Process is ready to serve requests; raft / metastore / dependencies are reachable. |
| `/ready` | `503` | Not ready: still initialising, raft has no leader for required shards, or actively draining. |

The `/metrics` endpoint (also plain HTTP) exposes Prometheus
metrics; see [`observability.md`](observability.md) for the full
catalogue.

Recommended Kubernetes probes:

```yaml
livenessProbe:
  httpGet: { path: /health, port: 7003 }
  initialDelaySeconds: 30
  periodSeconds: 10

readinessProbe:
  httpGet: { path: /ready, port: 7003 }
  initialDelaySeconds: 10
  periodSeconds: 5
  failureThreshold: 3
```

Drain triggered by Kubernetes `preStop` hook:

```yaml
lifecycle:
  preStop:
    exec:
      command: ["rhizome-ctl", "node", "drain", "$(POD_NAME)", "--timeout", "30s"]
```

This gives `rhizome-node` a clean window to reject new sessions,
finish in-flight transactions, transfer leaderships, and exit
without dropped commits.
