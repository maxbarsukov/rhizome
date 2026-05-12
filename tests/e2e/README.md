# E2E tests

End-to-end tests for the full rhizome stack: docker compose brings up
etcd + three rhizome-node raft voters + orchestrator + gateway, and
pytest drives GraphQL through the gateway. Reads and writes traverse
the real wire: GraphQL -> gateway resolvers -> gRPC `rhizome.v1.Rhizome`
on the shard leader -> raft propose + apply -> bedrock commit.

## Run

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r tests/e2e/requirements.txt
pytest tests/e2e/ -v
```

Useful environment knobs:

| var                          | effect                                                          |
| ---------------------------- | --------------------------------------------------------------- |
| `RHIZOME_E2E_SKIP_BUILD=1`   | skip `docker compose --build` (reuse cached images)             |
| `RHIZOME_E2E_KEEP=1`         | leave the stack running after the suite finishes                |
| `RHIZOME_E2E_EXTERNAL=1`     | don't manage compose lifecycle; assume stack is already up      |
| `RHIZOME_E2E_UP_TIMEOUT=900` | raise the `up --wait` timeout (default 15 min for rocksdb build) |
| `RHIZOME_E2E_GATEWAY=URL`    | override default `http://127.0.0.1:8081`                        |
| `RHIZOME_E2E_CHAOS=1`        | opt into the chaos suite (`test_deadlock_chaos.py`)             |

mTLS: `deploy/docker-compose.yml` mounts `deploy/tls/` into all internal
containers. The bundle is not in git - generate it once per checkout
via `deploy/scripts/gen-test-pki.sh`, then `docker compose up`. The
HTTP GraphQL endpoint at `http://127.0.0.1:8081` stays unauthenticated
for E2E pytest.

The `fresh_gateway` fixture tears down and rebuilds the stack for a
clean data plane. Only the consistency and failover tests use it
because each cycle costs ~15 s; everything else picks unique vertex
ids via the `unique_id` fixture and shares one live cluster.

## Transaction coverage

Two files cover the transactional GraphQL surface:

* **`test_isolation_levels.py`** - `beginTransaction(isolation: ...)`:
  - `test_snapshot_isolation_pins_reader_to_start_ts`
  - `test_read_your_writes_inside_a_single_tx`
  - `test_serializable_pivot_aborts_one_of_write_skew_pair` -
    classic write-skew; the SSI pivot rule (Cahill-Fekete-Rohm)
    aborts at least one tx.

* **`test_lock_aware_traverse.py`** - tx-bound traverse must feed the
  SSI conflict graph:
  - `test_serializable_traverse_records_read_set_and_detects_write_skew`
  - `test_serializable_long_traversal_does_not_hang` - 1k-vertex
    chain capacity smoke under SERIALIZABLE.

## Chaos suite

`test_deadlock_chaos.py` runs ~30-60 s per scenario (workload + kill
+ recovery + restart) and is off by default to keep `pytest tests/e2e/`
fast. The collection-time hook in `conftest.py` skips every
`@pytest.mark.chaos` test unless `RHIZOME_E2E_CHAOS=1`.

```bash
# Run only chaos scenarios:
RHIZOME_E2E_CHAOS=1 pytest tests/e2e/test_deadlock_chaos.py -v

# Run everything except chaos:
pytest tests/e2e/ -m "not chaos"
```
