# norupo-server

The [Norupo](https://github.com/Mahmoud-walid/Norupo-tunnel) edge server: a
gRPC control plane for agents, public HTTP and raw TCP ingress, and an
internal peer listener that lets any node in a cluster serve any tunnel.

```sh
cargo install norupo-server   # or: cargo binstall norupo-server

norupo-server --base-domain tunnel.example.com --tokens-file /etc/norupo/tokens.json
```

Edge nodes scale horizontally behind a plain L4 load balancer by sharing a
Redis routing table (`--redis-url`). See the
[project README](https://github.com/Mahmoud-walid/Norupo-tunnel#readme),
[ARCHITECTURE.md](https://github.com/Mahmoud-walid/Norupo-tunnel/blob/main/docs/ARCHITECTURE.md)
and [SCALING.md](https://github.com/Mahmoud-walid/Norupo-tunnel/blob/main/docs/SCALING.md).

Licensed under Apache-2.0.
