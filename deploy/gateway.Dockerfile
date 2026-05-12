# syntax=docker/dockerfile:1.7
# Multi-stage build for the GraphQL-over-HTTP gateway.

FROM eclipse-temurin:21-jdk-jammy AS builder
WORKDIR /build

# proto/ must be in the build context - protobuf-gradle regenerates stubs from it.
COPY control-plane /build/control-plane
COPY proto /build/proto
WORKDIR /build/control-plane

RUN ./gradlew --no-daemon :gateway:installDist

FROM eclipse-temurin:21-jre-jammy AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --uid 10001 rhizome

COPY --from=builder /build/control-plane/gateway/build/install/gateway /opt/gateway

USER rhizome
WORKDIR /home/rhizome

EXPOSE 8081

ENTRYPOINT ["/opt/gateway/bin/gateway"]
