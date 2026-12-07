# CLAUDE.md

Instructions for Claude Code sessions working in this repository. Everything
written to the repository — code, comments, docs, commit messages, PR text —
is in English.

## Merging to `main`

The maintainer has standing approval for work to land on `main` without
waiting for them:

- When a piece of work is finished and pushed to its branch, merge it into
  `main` right away. Prefer a fast-forward; otherwise a merge commit.
- Merge open pull requests the same way, as long as they merge cleanly.
- Only stop and ask when there is a conflict, i.e. the branch does not merge
  cleanly into the current `main`. Never resolve someone else's conflict by
  rewriting their history, and never force-push `main`.
- After merging, watch the CI run on `main`. If it fails because of the merged
  work, fix it and merge the fix the same way.

This approval covers merging; it does not cover tagging releases, publishing
to crates.io or GHCR, or changing repository settings.

## Before pushing

```sh
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

The Pebble ACME tests skip themselves unless `NORUPO_PEBBLE_BIN` and
`NORUPO_CHALLTESTSRV_BIN` point at the Pebble binaries; CI always runs them.
`cargo package --workspace` should be verified in a fresh `CARGO_TARGET_DIR`
(see the `crates-package` job in `.github/workflows/ci.yml` for why).

## Orientation

- `crates/norupo-proto`: the wire contract (`proto/norupo/v1/tunnel.proto`).
- `crates/norupo-core`: routing keys, routing table, auth, shared KV store.
- `crates/norupo-server`: the edge (control plane, ingress, TCP, peer
  hand-off, built-in TLS).
- `crates/norupo`: the agent CLI and library.
- `deploy/`: Docker Compose stacks. `docs/`: architecture and scaling.
- `ROADMAP.md`: planned work and good first issues. `CHANGELOG.md`: add an
  entry under `[Unreleased]` for every user-visible change.
