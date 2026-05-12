# Contributing to rhizome

Hey! We're glad you're thinking about contributing to **rhizome**. This guide
covers the development setup, the test matrix you're expected to run locally
before opening a PR, the code-style gate, and the conventions we use for
commits and branches.

## Table of contents

1. [Development environment](#dev-env)
2. [Building from source](#building)
3. [Running the test suites](#testing)
4. [Code style and linting](#style)
5. [Commit conventions](#commits)
6. [Branch naming](#branches)
7. [Pull-request workflow](#prs)
8. [What kinds of contributions are welcome?](#welcome)

---

## Development environment <a name="dev-env"></a>

You'll need:

- **Rust stable** (MSRV 1.88) — `rust-toolchain.toml` pins to the
  `stable` channel; the workspace declares `rust-version = "1.88"`
  in `Cargo.toml`.
  `rustup` will pick it up automatically the first time you build.
- **JDK 21** — Eclipse Temurin or any other JDK 21 distribution works.
  The Gradle wrapper in `control-plane/` fetches the right Gradle version.
- **Docker 24+** with `docker compose v2` for the integration and E2E
  test stack.
- **Python 3.11+** for the end-to-end suite.

On a fresh machine:

```bash
# Rust toolchain (the pin in rust-toolchain.toml does the rest).
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# Helpful Rust tooling.
cargo install cargo-nextest cargo-tarpaulin

# JDK 21 + Docker — see your OS package manager.
```

## Building from source <a name="building"></a>

```bash
# Rust workspace — all crates and binaries.
cargo build --workspace --release

# Kotlin control plane.
( cd control-plane && ./gradlew build )
```

The build is deterministic: `Cargo.lock` and `gradle/wrapper/gradle-wrapper.properties`
are committed, and CI runs `cargo check --workspace --locked` on every PR.

## Running the test suites <a name="testing"></a>

```bash
# Rust unit + integration tests.
# --test-threads=1 serialises the few tests that share a RocksDB
# instance, which otherwise flakes on under-provisioned CI runners.
cargo test --workspace --release -- --test-threads=1

# Kotlin tests, including detekt and the Kover coverage gate.
( cd control-plane && ./gradlew test koverVerify detekt )

# Python end-to-end suite (boots the docker-compose stack).
./deploy/scripts/gen-test-pki.sh
docker compose -f deploy/docker-compose.yml up -d --wait
( cd tests/e2e && pip install -r requirements.txt && pytest -v )
docker compose -f deploy/docker-compose.yml down -v

# Chaos sub-suite (optional, slow: ~10 min).
RHIZOME_E2E_CHAOS=1 ( cd tests/e2e && pytest -v -m chaos )
```

CI runs all three suites on every PR; PRs cannot be merged until they're
green. If a test flakes locally and you can reproduce it, please open an
issue with the seed and timing.

## Code style and linting <a name="style"></a>

```bash
# Rust — clippy with -D warnings and rustfmt.
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check

# Kotlin — detekt with baseline; new violations fail the build.
( cd control-plane && ./gradlew detekt )
```

A few project-specific rules:

- **No `TODO` / `FIXME` / `XXX` / `HACK` comments in committed code.**
  If something needs follow-up, open an issue and link it from the PR.
- **Comments explain *why*, not *what*.** Don't paraphrase the code into
  a comment above it.
- **Avoid `unimplemented!()` / `todo!()`** in `pub` API surfaces. Either
  finish the work or hide the surface behind a feature flag.

## Commit conventions <a name="commits"></a>

We follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/).
The first line of every commit message looks like:

```
<type>(<optional scope>): <short summary>
```

Allowed types:

| Type     | When to use it                                                |
| :------- | :------------------------------------------------------------ |
| `feat`   | User-visible new functionality.                               |
| `fix`    | Bug fix.                                                      |
| `perf`   | Performance improvement without changing behaviour.           |
| `refactor` | Internal restructuring with no behavioural change.          |
| `docs`   | Documentation only.                                           |
| `test`   | Tests only.                                                   |
| `ci`     | CI / GitHub Actions / dependabot changes.                     |
| `chore`  | Build glue, dependency bumps, repo hygiene.                   |
| `style`  | Formatting / whitespace, no logical change.                   |

Examples:

```
feat(transactions): add savepoint support to TxHandle
fix(bedrock): close iterator on early return in scan_edges_at
docs: clarify mTLS hostname matching in deployment.md
```

The body, if any, should explain the *why* and the user-visible impact.
Long bodies are encouraged for non-trivial changes — they are the
durable record future contributors will read.

## Branch naming <a name="branches"></a>

```
<type>/<short-slug>
```

Examples: `feat/vector-index-flat`, `fix/lock-probe-deadlock`,
`docs/deployment-mtls-rotation`. Keep the slug under ~40 characters and
prefer hyphens over underscores.

## Pull-request workflow <a name="prs"></a>

1. Fork the repository (or create a branch if you have push access).
2. Make your change, with tests, on a feature branch.
3. Run the full local test matrix (`cargo test --workspace`,
   `./gradlew test detekt`, the Python E2E suite, formatter and
   clippy checks).
4. Push the branch and open a PR against `main`. The PR template will
   ask for a summary, a test plan, and a checklist.
5. CI will run automatically. PRs cannot merge red.
6. A reviewer will leave comments. Address them with follow-up commits
   (we squash on merge, so the intermediate history is fine).
7. Once approved and green, a maintainer will squash-merge the PR.

## What kinds of contributions are welcome? <a name="welcome"></a>

- **Bug reports** with a minimal reproducer.
- **Performance regressions** with a baseline and a measurement.
- **Documentation improvements** — typos, clarifications, missing
  examples.
- **Feature work** — please open an issue first to discuss the design,
  unless the change is small and self-contained.
- **Test coverage** for under-tested modules (run `cargo tarpaulin
  --workspace --out Html` to see where).

If you're not sure whether something fits, open a discussion in
[GitHub Discussions](https://github.com/maxbarsukov/rhizome/discussions)
and we'll figure it out together.
