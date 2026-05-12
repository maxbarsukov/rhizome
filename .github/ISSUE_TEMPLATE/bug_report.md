---
name: Bug report
about: Report a defect — something does not work as documented
title: "bug: "
labels: ["bug", "triage"]
assignees: []
---

## What happened?

<!-- A clear, factual description of the unexpected behaviour. Include the exact error
message if there is one. -->

## What did you expect to happen?

<!-- What did you expect rhizome to do instead? -->

## Reproduction

<!-- The minimum number of commands or GraphQL/gRPC calls needed to trigger the issue,
from a clean cluster. If reproduction requires existing data, describe the data shape. -->

```bash
# commands here
```

## Environment

- **rhizome version**: <!-- e.g. v0.3.0, or commit SHA -->
- **Deployment**: <!-- docker-compose / from source / your own setup -->
- **Host OS / kernel**: <!-- e.g. Ubuntu 22.04, Linux 6.6.7 -->
- **Rust toolchain** (if building from source): <!-- `rustc --version` -->
- **JDK** (if running the control plane locally): <!-- `java -version` -->

## Additional context

<!-- Logs (`docker compose logs`), stack traces, screenshots from Grafana — anything
that helps diagnose the issue. Please redact secrets and PII. -->
