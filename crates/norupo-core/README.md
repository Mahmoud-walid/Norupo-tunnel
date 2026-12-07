# norupo-core

Transport-agnostic domain logic shared by the
[Norupo](https://github.com/Mahmoud-walid/Norupo-tunnel) edge and agent:

* `routing` — host canonicalisation and routing keys (`my-app.tunnel.com`, `tcp:20042`).
* `registry` — the routing table trait, with an in-memory implementation and an
  atomic, owner-checked, TTL'd Redis implementation (feature `redis-registry`,
  on by default).
* `auth` — the `AuthProvider` trait and a static-token implementation.

This crate never depends on `tonic` or `hyper`. Most users want
[`norupo`](https://crates.io/crates/norupo) or
[`norupo-server`](https://crates.io/crates/norupo-server) instead.

Licensed under Apache-2.0.
