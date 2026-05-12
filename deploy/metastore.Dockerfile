# syntax=docker/dockerfile:1.7
# Multi-stage build for the rhizome-metastore binary - runs as a 3-voter raft group.
# See ADR-005, ADR-008.

FROM rust:1-bookworm AS builder
WORKDIR /build

# clang+cmake: vendored rocksdb. protoc: tonic-build. libssl-dev: raft-rs + reqwest.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        clang \
        cmake \
        pkg-config \
        libssl-dev \
        protobuf-compiler \
 && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY rust-toolchain.toml ./
COPY crates ./crates
COPY proto ./proto

RUN cargo build --release --bin rhizome-metastore

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --home-dir /var/lib/rhizome-metastore --uid 10001 rhizome \
 && mkdir -p /var/lib/rhizome-metastore \
 && chown -R rhizome:rhizome /var/lib/rhizome-metastore

COPY --from=builder /build/target/release/rhizome-metastore /usr/local/bin/rhizome-metastore

USER rhizome
WORKDIR /var/lib/rhizome-metastore

# gRPC (MetastoreService), raft transport (peer-to-peer), health/metrics.
EXPOSE 7780 7790 7783

ENTRYPOINT ["/usr/local/bin/rhizome-metastore"]
