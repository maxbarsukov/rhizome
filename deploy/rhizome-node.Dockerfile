# syntax=docker/dockerfile:1.7
# Multi-stage build for the rhizome-node binary. Build context must be the repo root.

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

RUN cargo build --release --bin rhizome-node

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --home-dir /var/lib/rhizome --uid 10001 rhizome \
 && mkdir -p /var/lib/rhizome/data \
 && chown -R rhizome:rhizome /var/lib/rhizome

COPY --from=builder /build/target/release/rhizome-node /usr/local/bin/rhizome-node

USER rhizome
WORKDIR /var/lib/rhizome

# gRPC, raft peer, health/metrics.
EXPOSE 7000 7001 7003

ENTRYPOINT ["/usr/local/bin/rhizome-node"]
