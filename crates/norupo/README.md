# norupo

The `norupo` agent: expose a local port through a self-hosted
[Norupo](https://github.com/Mahmoud-walid/Norupo-tunnel) edge.

```sh
cargo install norupo          # or: cargo binstall norupo

norupo http 3000 --server https://edge.example.com:7000 --token "$NORUPO_TOKEN"
norupo tcp 5432 --server https://edge.example.com:7000 --token "$NORUPO_TOKEN"
```

The crate is also a library: `norupo::run` drives an agent in-process, which is
what the edge's end-to-end tests use.

You need an edge to connect to — see
[`norupo-server`](https://crates.io/crates/norupo-server) and the
[project README](https://github.com/Mahmoud-walid/Norupo-tunnel#readme).

Licensed under Apache-2.0.
