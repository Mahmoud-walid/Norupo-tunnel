# Roadmap

This is where Norupo is going and where help is most welcome. It is a plan,
not a promise: priorities move as people use the project and tell us what
hurts. To work on something, open an issue (or comment on the existing one)
first, so two people do not build the same thing.

## Shipped

- HTTP(S) tunnels by hostname, raw TCP tunnels by port.
- One multiplexed gRPC stream per agent, with per-stream flow control.
- Horizontal scaling on a shared Redis routing table, with cross-node
  hand-off for HTTP, HTTPS and TCP and no load-balancer affinity.
- Built-in TLS: any ACME CA (HTTP-01), a private CA run by the edge, or
  certificate files. Certificates are issued on demand, shared across nodes
  and renewed automatically.
- A self-contained Docker Compose deployment (single edge, offline ACME,
  cluster) and multi-arch images on GHCR.
- Prebuilt binaries for Linux (static), macOS and Windows; AUR and a signed
  pacman repository; crates.io.

## Next

These are the larger pieces most likely to land in the next releases.

- **WebSocket and other HTTP upgrades.** The protocol already marks upgrade
  requests (`HttpRequestHead.upgrade`) and the edge's listeners keep
  connections upgradable; the agent still has to answer `101` and switch the
  stream to raw bytes, the way TCP streams already work.
- **TLS-ALPN-01.** Validate ACME on port 443 only, for hosts where port 80 is
  blocked. The listener already selects a certificate per handshake, so the
  challenge certificate slots into the same resolver.
- **Bandwidth limits.** `Limits.max_bytes_per_second` is carried to the agent
  but not enforced. Enforce it at the edge per account, using the existing
  flow-control windows as the throttle.
- **Prometheus metrics** on the internal listener: sessions, tunnels, streams,
  bytes, hand-offs and certificate expiry, all labelled by node.
- **Agent config file.** Run several tunnels from one `norupo` process
  (`norupo start -c norupo.toml`) over a single session, which the protocol
  already allows.
- **Access control per tunnel:** HTTP basic auth and IP allowlists, enforced at
  the edge before a request ever reaches the agent.
- **Kubernetes:** a Helm chart for an edge fleet on Redis, with readiness wired
  to `/__norupo/healthz`.

## Later

- UDP tunnels (DNS, game servers, WireGuard), as a new stream kind.
- ACME DNS-01 through a small provider interface, for wildcard certificates.
- A request inspector in the agent: view and replay recent requests locally.
- Reconnect steering: `Shutdown.reconnect_to` is in the protocol so a draining
  node can point its agents at a specific peer, but nothing uses it yet.
- An admin API and dashboard on the internal listener.

## Good first issues

Each of these is small, self-contained, and touches one area of the code. They
are good ways to learn the codebase. Every one should come with a test; the
existing suites in `crates/norupo-server/tests/` show how to start a real edge
and agent in a few lines.

1. **Send the real scheme in `X-Forwarded-Proto`.** The agent always sends
   `https` (`crates/norupo/src/agent.rs`), even for visitors on plain HTTP.
   Add a `scheme` field to `HttpRequestHead` in
   `crates/norupo-proto/proto/norupo/v1/tunnel.proto`, set it in the edge's
   ingress (which already knows whether the connection was TLS), and fall back
   to `https` when an older edge leaves it empty.
2. **Serve the private CA over HTTP.** With `--tls self-signed`, clients copy
   `ca.pem` out of `--tls-dir` by hand. Serve it at `GET /__norupo/ca.pem` on
   the public HTTP listener, and print its SHA-256 fingerprint at startup so
   people can check what they downloaded.
3. **`norupo doctor --json`.** Give the agent's diagnostics a machine-readable
   output for scripts and CI (`crates/norupo/src/main.rs`).
4. **Shell completions.** Add `norupo completions <shell>` and
   `norupo-server completions <shell>` with `clap_complete`, and ship the
   files in the Linux archives and the AUR packages.
5. **A token generator.** Add `norupo-server token new --account <id>`, which
   prints a random token and the JSON entry to paste into `tokens.json`
   (format in `crates/norupo-server/src/tokens.rs`).
6. **Show certificate expiry in `/__norupo/healthz`** on the internal listener,
   so monitoring can alert before a renewal problem becomes an outage.
7. **Template the HAProxy TCP range.** `deploy/haproxy.cfg` hardcodes
   `20000-20019`, while `.env` makes the range configurable. Make the two agree,
   for example with HAProxy's environment-variable expansion.
8. **Reload `tokens.json` on `SIGHUP`**, so adding a user does not need a
   restart.

If you want to take one, say so on the issue. Questions are welcome on any of
them: start a discussion, or open a draft pull request early.
