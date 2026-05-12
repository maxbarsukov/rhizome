#!/usr/bin/env bash
# Generate a self-signed PKI for local docker-compose mTLS. Dev/CI only -
# production deploys use an external issuer.
#
# Usage: ./deploy/scripts/gen-test-pki.sh [output-dir]   (default: deploy/tls)

set -euo pipefail

OUT_DIR="${1:-deploy/tls}"
mkdir -p "$OUT_DIR"
cd "$OUT_DIR"

DAYS=365

openssl req -x509 -newkey rsa:2048 -nodes \
    -keyout ca.key -out ca.crt \
    -days "$DAYS" \
    -subj "/CN=rhizome-test-ca" \
    >/dev/null 2>&1
chmod 644 ca.key ca.crt

# SAN must include the docker-compose service name so peers verify by hostname.
for host in node1 node2 node3 metastore1 metastore2 metastore3 \
            orchestrator1 orchestrator2 gateway; do
    openssl req -newkey rsa:2048 -nodes \
        -keyout "${host}.key" -out "${host}.csr" \
        -subj "/CN=${host}" \
        >/dev/null 2>&1
    openssl x509 -req -in "${host}.csr" \
        -CA ca.crt -CAkey ca.key -CAcreateserial \
        -out "${host}.crt" -days "$DAYS" \
        -extfile <(printf "subjectAltName=DNS:%s,DNS:localhost,IP:127.0.0.1" "$host") \
        >/dev/null 2>&1
    rm -f "${host}.csr"
    chmod 644 "${host}.key" "${host}.crt"
done

rm -f ca.srl

echo "PKI written to $(pwd):"
ls -1 | sed 's/^/  /'
