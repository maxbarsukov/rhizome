# Security architecture

This document describes the security architecture of rhizome — the
threat model, the defence-in-depth layers, and the cryptographic
primitives in use.

For **vulnerability disclosure** see the root
[`SECURITY.md`](../SECURITY.md). For **operational PKI
procedures** see [`deployment.md §3`](deployment.md#pki). This
document is the design reference.

## Table of contents

1. [Threat model](#threats)
2. [Defence in depth](#depth)
3. [Mutual TLS between every internal hop](#mtls)
4. [Client authentication](#authn)
5. [Authorisation: ABAC at the transaction boundary](#authz)
6. [Field-level encryption](#fle)
7. [Cryptographic shredding](#shred)
8. [Audit log](#audit)
9. [Rate limiting and quota](#rate)
10. [Multi-tenancy isolation](#tenancy)
11. [Secret management](#secrets)
12. [Hardening checklist](#hardening)

---

## 1. Threat model <a name="threats"></a>

The threats the architecture takes seriously:

| Adversary | Capability | Mitigation |
| :-------- | :--------- | :--------- |
| **Network adversary** | Reads and modifies traffic between any two rhizome processes; controls intermediate routers. | Mandatory mTLS on every internal hop (see [§3](#mtls)). |
| **Compromised tenant** | A legitimate tenant tries to read or modify another tenant's data. | ABAC at the transaction boundary (see [§5](#authz)) plus key isolation in storage (see [§6](#fle)). |
| **Compromised application user** | A user inside an authorised tenant tries to escalate privileges. | RBAC policies enforced via the same ABAC engine; JWT-bearer authentication at the gateway. |
| **Disk-level adversary** | Reads SST files directly from disk after a hardware loss or unauthorised host access. | Field-level encryption with deterministic AEAD (see [§6](#fle)). |
| **Operator with read access** | An operator with cluster credentials tries to read data they should not. | Same field-level encryption — application keys are stored in a KMS the operator does not control. |
| **Disgruntled user requesting GDPR erasure** | Standard "right to be forgotten". | Cryptographic shredding via KMS key destruction (see [§7](#shred)). |
| **Tamper attempt on the audit log** | An attacker tries to silently rewrite history (delete an offending operation). | Merkle-chained WORM audit log (see [§8](#audit)). |

**Out of scope** for this architecture:

- Side-channel attacks against the CPU running rhizome. Use a
  confidential-computing host (SEV-SNP, TDX, SGX) if this is in
  scope for your deployment.
- Physical memory dumps of a running node. The keys are in memory
  for the duration of decryption operations; a memory-bus attacker
  can extract them. If physical-host trust is in your threat model,
  use a confidential-computing platform.
- DoS attacks targeting individual nodes. Rate limiting
  (see [§9](#rate)) raises the cost but does not eliminate the
  attack surface; that is the job of the deployment's L4 / L7
  firewall.

## 2. Defence in depth <a name="depth"></a>

```
+--------------------------------------------------+
|  L0: Application JWT auth                        |  who is the user?
+--------------------------------------------------+
|  L1: ABAC policy at transaction boundary         |  what may they do?
+--------------------------------------------------+
|  L2: Per-tenant rate limit / quota               |  not too much, not too fast
+--------------------------------------------------+
|  L3: Mutual TLS between every internal process   |  trust the channel
+--------------------------------------------------+
|  L4: Field-level encryption at rest              |  encrypt at the boundary
+--------------------------------------------------+
|  L5: KMS-backed key hierarchy                    |  hardware-rooted secrets
+--------------------------------------------------+
|  L6: Merkle-chained WORM audit log               |  detect after the fact
+--------------------------------------------------+
```

Each layer is independently configurable; turning off one layer
does not automatically disable the others. The shipped defaults
have all six layers enabled.

## 3. Mutual TLS between every internal hop <a name="mtls"></a>

Every internal gRPC connection — node ↔ node raft, gateway ↔ node,
orchestrator ↔ node, gateway ↔ metastore — uses mutual TLS with
X.509 certificates signed by the cluster CA.

The cryptographic specifics:

- **TLS 1.3** exclusively. TLS 1.2 is disabled by configuration.
- **Cipher suites:** `TLS_AES_256_GCM_SHA384`,
  `TLS_CHACHA20_POLY1305_SHA256`. `TLS_AES_128_GCM_SHA256`
  available but not preferred.
- **Key exchange:** X25519 by default; secp384r1 as fallback.
- **Certificate algorithm:** ECDSA on P-384 (default) or
  RSA-3072 (fallback for HSMs that do not expose ECDSA).

The handshake verifies both directions:

- **Client side** checks the server certificate against the CA
  bundle and the expected DNS name (matched against CN or SAN).
- **Server side** checks the client certificate against the same
  CA bundle and the client's allowed role (every certificate
  carries a role hint in its CN — `gateway`, `node`, `orchestrator`,
  `ctl`).

For PKI operations (generation, rotation, revocation) see
[`deployment.md §3`](deployment.md#pki).

## 4. Client authentication <a name="authn"></a>

The gateway authenticates application requests with **bearer JWT**:

```http
POST /graphql
Authorization: Bearer eyJhbGciOiJSUzI1NiIs…
Content-Type: application/json

{ "query": "...", "variables": {...} }
```

JWT claims that the gateway requires:

| Claim | Required? | Meaning |
| :---- | :-------: | :------ |
| `sub` | yes | Subject — the user id, used by ABAC. |
| `tenant` | yes | Tenant id; every storage key is namespaced by this. |
| `roles` | yes | Array of role names; ABAC policies bind permissions to roles. |
| `iat`, `exp` | yes | Issued-at / expiry. `exp` is enforced strictly. |
| `aud` | yes | Must include `rhizome`. |
| `iss` | yes | Issuer that the gateway's `jwks_url` is configured to trust. |

The signing algorithm is configured per deployment:

- **HS256/HS512** with a symmetric secret (development only).
- **RS256/RS512** or **ES256/ES384** with a JWKS endpoint
  (production default).

Token rotation is the operator's responsibility; rhizome trusts
the JWT issuer to enforce its own rotation cadence.

For cross-language clients that prefer mTLS over JWT, the gateway
can be configured to accept a client certificate in lieu of a
bearer token; the subject DN maps to `sub`, and a SAN extension
carries the tenant claim.

## 5. Authorisation: ABAC at the transaction boundary <a name="authz"></a>

The authorisation layer is **attribute-based access control**
(ABAC). Permissions are decided against the full context — user
attributes, resource attributes, action, environment — rather
than purely against a role-permission matrix.

### Policy DSL

Policies are written in a Rego-derived DSL. A small example:

```rego
package rhizome.authz

# Default deny.
default allow := false

# Anyone in the same tenant can read their own data.
allow {
    input.action == "read"
    input.resource.tenant == input.subject.tenant
}

# Only the data owner can modify vertices marked as PII.
allow {
    input.action in ["create", "update", "delete"]
    input.resource.kind == "vertex"
    not input.resource.properties.pii
}

allow {
    input.action in ["create", "update", "delete"]
    input.resource.kind == "vertex"
    input.resource.properties.pii
    input.resource.properties.owner == input.subject.sub
}

# Admins bypass tenant scoping but still log every access.
allow {
    "admin" in input.subject.roles
}
```

Policies are stored in the metastore under
`/control/abac/policies/{tenant}` and reloaded on update via the
standard watch stream — no node restart needed.

### Enforcement point

ABAC checks run **at the transaction boundary**, before any
prewrite reaches storage. The transaction manager calls into
`spanish-inquisition` for every read and every buffered write;
any deny short-circuits the operation with a `PERMISSION_DENIED`
gRPC status and never enters the raft log.

This placement is the strongest possible: an unauthorised write
is invisible in raft, in MVCC, in MVCC-edges, in audit log
*content* (the audit log records the *attempt*, not the
unauthorised data).

### RBAC as a special case

RBAC is implemented as a thin layer of policies that bind roles
to action permissions:

```rego
# Map "viewer" role to read-only permissions.
allow {
    "viewer" in input.subject.roles
    input.action == "read"
}
```

Operators who prefer the simpler RBAC mental model can stay
inside it; the engine does not require ABAC-style attribute
predicates.

## 6. Field-level encryption <a name="fle"></a>

Fields marked as PII (or otherwise sensitive) are encrypted
**before** they enter storage. The algorithm is **AES-GCM-SIV**
— deterministic AEAD (Gueron, Lindell, 2015) — chosen for two
properties:

1. **Deterministic.** Encrypting the same value with the same
   key produces the same ciphertext. This lets the storage layer
   build a *searchable* index over encrypted values — a `WHERE
   email = 'alice@example.com'` query encrypts the literal with
   the same key and looks up the ciphertext directly.
2. **AEAD.** The ciphertext carries an authentication tag, so a
   disk-level adversary cannot tamper with stored bytes without
   the integrity check failing on decryption.

### Key hierarchy

```
KMS root key (HSM)
    |
    +-- per-tenant KEK    (key-encryption key, never leaves KMS)
            |
            +-- per-tenant DEK   (data-encryption key, fetched on-demand,
                                  cached in-process for a configurable TTL)
                    |
                    +-- ciphertext of an encrypted field
```

- **KMS choices:** any KMS that implements an Envelope API.
  Tested integrations include AWS KMS, GCP Cloud KMS, HashiCorp
  Vault Transit. The interface is pluggable via the
  `KeyProvider` trait.
- **DEK rotation:** per-tenant DEKs rotate on a schedule (default
  30 days). Old ciphertexts decrypt with the historical DEK;
  background re-encryption tasks gradually migrate them to the
  current DEK.
- **Cache:** DEKs are cached in process memory for a configurable
  TTL (default 5 minutes). On TTL expiry the next decryption
  fetches a fresh DEK from KMS.

### What is encrypted

The schema marks fields with `@encrypted` (deterministic search)
or `@encryptedRandom` (random nonce, no search support):

```graphql
type Person @schema {
  id:    ID!
  name:  String!
  email: String! @encrypted          # deterministic; searchable
  ssn:   String  @encryptedRandom    # random; not searchable
}
```

Unencrypted fields stay in plaintext on disk. The decision is per
field, not per row.

### Disk-level encryption

In addition to field-level encryption, the deployment can wrap
the entire RocksDB write path in **AES-256** using the
`rocksdb-encryption` plug-in. This guards against an adversary who
steals raw SST files but lacks the application-level keys. It
does **not** replace field-level encryption — the two layers
defend against different threats.

## 7. Cryptographic shredding <a name="shred"></a>

GDPR "right to be forgotten" is implemented as **key destruction**:

1. A user requests erasure through the application.
2. The application calls `rhizome-ctl gdpr shred --subject sub-12345`.
3. `rhizome-ctl` walks the schema, finds every encrypted field
   keyed to the subject, and verifies that every reference is
   under the per-subject DEK.
4. The KMS is asked to **delete** the per-subject DEK.
5. The encrypted bytes remain on disk but are no longer
   recoverable; the next compaction physically discards them.

Properties:

- **Instant.** A single KMS call. No need to rewrite SST files
  synchronously.
- **Auditable.** The shred operation is logged in the audit log
  (see [§8](#audit)) with the subject id and the destroyed key id.
- **Reversible only with backups.** A backup taken before the
  shred still contains the DEK. Operators concerned about
  irreversibility must also shred backups; the `backup shred`
  subcommand handles this.

## 8. Audit log <a name="audit"></a>

Every authentication, authorisation decision, mutation, and admin
action is recorded in an append-only audit log:

```json
{
  "ts": "2026-05-12T14:30:45.123Z",
  "subject": { "sub": "user-123", "tenant": "acme" },
  "action": "create_vertex",
  "resource": { "kind": "vertex", "tenant": "acme", "id": 42, "type": "Person" },
  "decision": "allow",
  "tx_id": 99,
  "request_id": "req-…"
}
```

Storage properties:

- **Append-only at the storage layer.** Audit entries land in a
  dedicated column family (`CF_AUDIT`) configured with
  `delete_obsolete_files_period_micros = 0`; no compaction
  rewrites can lose entries.
- **Merkle-chained.** Each entry carries
  `prev_hash = sha3_256(prev_entry_canonical_form)`; a verifier
  walks the chain from any anchor to detect tampering. Anchors are
  published hourly to an external store (S3 with object-lock, by
  default) — an attacker must compromise both the audit CF *and*
  the external anchor store to silently rewrite history.
- **Retention.** Minimum 1 year by default, per-tenant
  configurable. The retention loop refuses to delete entries
  before their `retention_until` timestamp.

Export:

- **SIEM streaming** via Syslog over TLS or CEF over an HTTPS
  webhook.
- **Cold storage** to S3 (per-day rollups) with the Merkle anchor
  pinned to S3 Object Lock.

Verification:

```bash
rhizome-ctl audit verify --from 2026-05-01 --to 2026-05-12
# Walks the Merkle chain, prints any tampered ranges.
```

## 9. Rate limiting and quota <a name="rate"></a>

The gateway enforces two kinds of limit:

### 9.1 Rate limit

A token bucket per `(tenant, endpoint)` tuple:

```toml
[rate_limit]
default_rps                = 1000
default_burst              = 5000
per_tenant.acme.rps        = 5000
per_tenant.acme.burst      = 25000
per_endpoint.knn.cost      = 5     # KNN consumes 5 tokens per call
per_endpoint.aggregate.cost = 3
```

Exceeding the bucket returns `RESOURCE_EXHAUSTED / RATE_LIMIT`
with a `Retry-After` hint. The hint is computed from the bucket's
current refill rate.

### 9.2 Quota

Hard per-tenant caps on resources:

| Resource | Default cap | Enforced where |
| :------- | :---------- | :------------- |
| Storage bytes | 100 GiB | At each commit (`RESOURCE_EXHAUSTED / QUOTA_EXHAUSTED`). |
| Vertices | 100 M | Same. |
| Edges | 1 B | Same. |
| Active sessions | 10 000 | At `BeginTx`. |
| Inflight RPCs | 1 000 | At every gRPC entry. |

Quota counters are stored in `/control/tenants/{tenant}/quota` in
the metastore; the gateway reads them with a short-TTL cache
(default 1 s).

## 10. Multi-tenancy isolation <a name="tenancy"></a>

Tenancy is enforced at three layers:

1. **Storage key namespace.** Every storage key carries a
   `tenant_id` prefix; the storage layer rejects cross-tenant
   keys before they reach a column family. Tenant separation is
   a structural property of the key encoding, not a policy check.
2. **ABAC.** Every policy receives `input.subject.tenant` and
   `input.resource.tenant`; the default-deny policy rejects any
   request where these do not match.
3. **DEK isolation.** Tenant A and tenant B use different DEKs
   wrapped by different KEKs; even raw disk access yields tenant-A
   ciphertext that tenant-B keys cannot decrypt.

Cross-tenant access by privileged users (auditors, support) goes
through a separate `admin` role whose policy explicitly allows
cross-tenant reads and is logged unconditionally.

## 11. Secret management <a name="secrets"></a>

The components that touch secrets:

| Secret | Where it lives | Who reads it |
| :----- | :------------- | :----------- |
| Cluster CA key | Offline (operator HSM or air-gapped host) | Only used to sign intermediate / leaf certificates. |
| Intermediate CA key | Bastion / HSM | Cert-manager / operator scripts when minting leaf certs. |
| Leaf certificate private keys | On disk, file mode `0600`, encrypted at rest by the host's disk encryption | Read only by the owning rhizome process. |
| KMS root key | Provider HSM | The `KeyProvider` integration; never leaves the KMS. |
| Per-tenant KEKs | KMS | Same. |
| JWT signing key | Out of scope (issued by an external IdP) | The IdP and the gateway's JWKS cache. |
| Configuration secrets (database URLs, S3 creds for audit backup) | Operator's secret store (Vault, AWS Secrets Manager) | Injected as environment variables at process start. |

The repository never stores production secrets. The development
PKI generated by `gen-test-pki.sh` is **not for production** and
each generated key carries a `Subject: development-only` marker
that production deployments can reject at the CA layer.

## 12. Hardening checklist <a name="hardening"></a>

A short, operationally-actionable checklist for production
deployments:

- [ ] Mutual TLS enabled (`RHIZOME_INSECURE` unset on every node).
- [ ] CA rotated within the last 12 months; leaf certs rotated within
      the last 30 days.
- [ ] JWT validation uses a JWKS endpoint with HTTPS, not a static
      symmetric secret.
- [ ] ABAC policy reviewed; default-deny confirmed at the policy
      bundle root.
- [ ] Field-level encryption enabled for every column flagged as
      PII in the schema.
- [ ] KMS audit log is enabled and reviewed for unexpected
      `DescribeKey` / `Decrypt` calls.
- [ ] Audit log Merkle anchors are pinned to an external store with
      object-lock.
- [ ] Audit log retention matches regulatory requirements (GDPR,
      SOC 2, HIPAA, …).
- [ ] Rate limits set per tenant; default rate is not "unlimited".
- [ ] Tenant quota in place; storage and QPS quotas enforced.
- [ ] Operating-system level hardening — disable `coredump`,
      enable `pmf`, set `vm.swappiness=0`, run on a current kernel.
- [ ] All processes run as a non-root user inside their containers.
- [ ] Network policies restrict ingress to the documented ports
      (see [`deployment.md §2`](deployment.md#networking)).
- [ ] Backups encrypted with a separate KMS key path and audited.
- [ ] Disaster-recovery drill executed within the last 90 days.
