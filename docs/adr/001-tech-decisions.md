# ADR-001: Rust for the data plane, Kotlin for the control plane

**Status:** Accepted.

**Date:** 2026-03-19 (initial release).

## Context

rhizome runs two kinds of code on very different latency budgets:

- **Data plane.** Storage engine, raft replication, transaction state
  machine, traversal compute. Every microsecond on this path multiplies
  by the request rate. Memory safety is non-negotiable — a use-after-free
  in the storage layer can corrupt persisted data. Concurrency is
  pervasive; the hot path is a tokio runtime with thousands of
  in-flight tasks.
- **Control plane.** GraphQL frontend, query planning, placement
  decisions, schema evolution, deadlock slow path. Latency budget is
  milliseconds per request, with the heavy lifting happening
  off-request in autonomic loops. Productivity-of-engineering matters
  more than peak throughput; rich ecosystems for HTTP, GraphQL, and
  ML inference matter a lot.

A single-language choice would force a compromise:

- Rust everywhere makes the GraphQL/HTTP layer painful (graphql-java
  has no equivalent of comparable maturity in Rust) and prevents
  reusing JVM ML tooling.
- JVM everywhere costs us sub-millisecond predictability in the
  storage path and rules out crates like `rocksdb` and `raft-rs` that
  are not first-class JVM citizens.
- Go everywhere is a middle ground but loses us the type system that
  catches the kind of subtle aliasing bugs the storage engine produces.

We picked the split deliberately rather than as a default.

## Decision

The data plane is implemented in **Rust** (stable channel, MSRV pinned
to 1.88 via `rust-toolchain.toml`). All nine workspace crates that
ship a binary or a library on the request path are Rust:

`bedrock`, `clockwork-ferryman`, `transaxxxtion`, `pathfinder-pete`,
`chrysalis`, `rhizome-common`, `rhizome-proto`, `rhizome-metastore`,
`rhizome-node`.

The control plane is implemented in **Kotlin** (JDK 21 LTS, Kotlin 2.x,
Ktor 2.3 for HTTP). Three Gradle modules:

`control-plane/common`, `control-plane/gateway`,
`control-plane/orchestrator`.

The two planes communicate **only** over gRPC. The schema is defined
in `proto/rhizome/v1/*.proto`; the Rust code uses `prost` + `tonic`,
the Kotlin code uses generated `protobuf-java` + `grpc-java`. No
JNI, no shared-memory tricks, no in-process embedding.

Cross-cutting infrastructure choices that follow from the split:

- **Protobuf** is the only wire schema language. It carries the gRPC
  surface, the raft log entries, the metastore values, and the bulk-load
  format. There is no JSON wire protocol below the gateway.
- **Tokio** is the only async runtime in Rust crates; nothing in the
  data plane uses `async-std` or `smol`.
- **HNSW** uses the `hnsw_rs` crate, which has a stable serialisation
  format and is good enough for the workloads on the bench page.

## Consequences

**Positive.**

- The data plane gets memory safety, predictable sub-millisecond
  latencies, and access to the mature `rocksdb` / `raft-rs` /
  `tonic` ecosystem.
- The control plane gets the JVM ML ecosystem (DJL, ONNX-Runtime, Apache
  Commons Math), the GraphQL toolchain (`graphql-java` is the de-facto
  reference implementation), and Ktor's idiomatic coroutine HTTP server.
- Protobuf-as-the-only-schema keeps the cross-language contract
  explicit. Every change to `*.proto` is reviewed, regenerated on both
  sides, and committed atomically.

**Negative.**

- CI matrix is two toolchains: Cargo (Rust 1.88 + clippy + rustfmt) and
  Gradle (JDK 21 + detekt + Kover). The CI file in
  `.github/workflows/ci.yml` runs four jobs (`rust`, `kotlin`, `docs`,
  `e2e-smoke`) to cover them.
- A "one-shot" refactor across the gRPC boundary is impossible by
  construction; any schema change requires editing the `.proto`, the
  Rust gRPC service, *and* the Kotlin gRPC stub atomically. This is
  the price of keeping the wire schema authoritative.
- Type information does not flow across the boundary. The Rust
  `Vertex` and the Kotlin `Vertex` are independently regenerated from
  the proto and must be kept logically aligned by tests, not by the
  compiler.

**Neutral.**

- Two binary sizes (one ELF for `rhizome-node`, one JAR for the
  gateway / orchestrator). Operators must build container images for
  both. The bundled `deploy/*.Dockerfile` set covers this.

## Alternatives considered

| Alternative | Why we did not pick it |
| :---------- | :--------------------- |
| All Rust | GraphQL story in Rust is workable (`async-graphql`) but the schema-stitching ergonomics and the ML library surface are notably worse than what `graphql-java` + JVM ML gives us. |
| All JVM | Sub-millisecond predictability on the storage path is hard on the JVM (GC pauses, JIT warmup, lack of an idiomatic `WriteBatch` over a native LSM). |
| All Go | A reasonable middle ground; lost on the strength of `raft-rs`, `rocksdb`, and Rust's ownership model for the storage path. Re-evaluated once at the start of the project and again at the foundation release. |
| C++ data plane | Memory safety on the storage path was our hard line. C++ would have given us `folly` and `RocksDB` native, but at the cost of soundness guarantees that Rust gives us for free. |
| Erlang/Elixir for control plane | Beautiful actor model, weaker static typing. The JVM ecosystem has longer track record for the specific subsystems this project leans on (graphql-java, jetcd / metastore clients, ONNX-Runtime), and Kotlin coroutines cover the actor patterns the orchestrator needs. |

## References

- [ADR-002: Hybrid logical clocks plus TrueTime](002-hybrid-time-vs-true-time.md) — follows from this split (the TrueTime oracle is a Rust crate, the gateway only consumes commit timestamps).
- [ADR-007: Plane layering and the metastore boundary](007-plane-layering.md) — refines this split by separating the metastore from the orchestrator.
- [Rust 1.88 release notes](https://blog.rust-lang.org/) — the MSRV we pinned to.
- [Project layout](../architecture.md) — full module-by-module description of what lives in which plane.
