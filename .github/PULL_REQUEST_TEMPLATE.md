## Summary

<!-- One or two sentences: what does this PR do, and why? -->

## Test plan

<!-- Bulleted checklist of what you ran locally and what reviewers should run. -->

- [ ] `cargo test --workspace --release -- --test-threads=1`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `cargo fmt --all -- --check`
- [ ] `( cd control-plane && ./gradlew build koverVerify detekt )`
- [ ] `( cd tests/e2e && pytest -v -m "not chaos" )` if the change touches request paths

## Checklist

- [ ] PR title follows [Conventional Commits](https://www.conventionalcommits.org/) (e.g. `feat(transactions): ...`).
- [ ] Added or updated tests for the behaviour change.
- [ ] Updated `CHANGELOG.md` under `## [Unreleased]` for user-visible changes.
- [ ] Updated `docs/` if the public API or operational surface changed.
- [ ] No `TODO` / `FIXME` / `dbg!` / `println!` left in committed code.
