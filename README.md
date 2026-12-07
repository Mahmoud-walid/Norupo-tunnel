# Norupo

A self-hosted, open-source local tunneling service written in Rust. Point a
public hostname at a port on your laptop, the way ngrok or `cloudflared` do —
except you run the edge.

```
  https://my-app.tunnel.example.com
            │
            ▼
   ┌──────────────────┐   gRPC bidi stream    ┌─────────────────┐
   │  norupo-server   │◀─────────────────────▶│     norupo      │
   │   (edge node)    │   (one per agent,     │   (your laptop) │
   └──────────────────┘    multiplexed)       └─────────────────┘
                                                      │
                                                      ▼
                                              http://localhost:3000
```

* **One HTTP/2 stream per agent, not per request.** Every public request is a
  logical stream multiplexed onto a single long-lived gRPC connection, so an
  edge node's stream table scales with the number of *agents*, not with traffic.
* **HTTP and raw TCP.** Web apps by hostname; databases, SSH and anything
  else by port.
* **The agent dials out.** Nothing has to reach your machine, so it works from
  behind NAT, corporate proxies and hotel wifi.
* **Horizontally scalable.** Edge nodes are stateless apart from a shared
  routing table; any node can serve any request. See [docs/SCALING.md](docs/SCALING.md).
* **Per-stream flow control.** A slow local service applies backpressure to the
  public upload instead of consuming edge memory.
* **TLS built in.** HTTPS and an encrypted control plane, with certificates
  from any ACME CA, a private CA the edge runs itself, or your own files.
* **Runs everywhere.** Linux (any distro, via static musl builds), macOS
  (Intel and Apple Silicon), Windows.

> **Status:** early, pre-1.0. HTTP and raw TCP tunnels, built-in TLS and
> multi-node clusters are complete and covered by end-to-end and cross-node
> tests, including a real ACME flow against Pebble. See the
> [roadmap](ROADMAP.md) for what comes next.

## Why Norupo

Exposing a local port to the internet is an everyday need: webhooks from a
payment provider, a demo for a client, a mobile app talking to a laptop, an
SSH session into a machine behind NAT. The popular tools solve it by running
the public edge *for* you. That is convenient, but every request then passes
through someone else's network, under their account, pricing, limits and
terms. Custom domains, reserved names and TCP ports are often paid extras.

Self-hosted alternatives exist and work well on one server. What is hard is
everything around them: certificates, a reverse proxy in front, and growing
past a single machine without sticky load balancing.

Norupo is built for that gap:

* **You own the edge.** It is one static binary or a ~5 MB container. Your
  traffic, logs and domain never touch a third party.
* **No sidecars for TLS.** The edge obtains certificates itself, from any ACME
  CA or from a private CA it runs. You need no Caddy, nginx, cert-manager or
  DNS-provider API.
* **It scales out, not just up.** Any number of edge nodes share one Redis
  routing table. A visitor can land on any node, and the connection is handed
  to the node holding the agent, for HTTP, HTTPS and TCP alike.
* **It is built for long-lived connections.** All of an agent's traffic shares
  one multiplexed gRPC stream with per-stream flow control, so a slow laptop
  slows its own tunnel, not the edge.

| | Norupo | ngrok | Cloudflare Tunnel | frp |
|---|---|---|---|---|
| Who runs the public edge | You | ngrok (hosted) | Cloudflare (its network) | You |
| Source | Edge and agent, Apache-2.0 | Agent closed source (v2 and later) | Agent (`cloudflared`) open source; edge is Cloudflare's | Apache-2.0 |
| Third-party account needed | No | Yes | Yes, for tunnels on your own domain | No |
| Automatic certificates, no proxy in front | Yes (any ACME CA, or a private CA) | Managed by ngrok | Managed by Cloudflare | Not built in |
| Several edge nodes, any node serves any tunnel | Yes (shared Redis routing table) | Operated by ngrok | Operated by Cloudflare | Not built in |
| HTTP and raw TCP | Yes | Yes | Yes (arbitrary TCP needs `cloudflared` or WARP on the client) | Yes, plus UDP |

<sub>Competitor columns summarise each project's public documentation as of
December 2026. These products change; check before relying on a row, and
corrections are welcome. frp is the closest relative and the better choice
today if you need UDP or its plugin ecosystem.</sub>

## Install

**Arch Linux, CachyOS, EndeavourOS, Manjaro** — via `paru` or `yay`:

```sh
paru -S norupo-bin     # prebuilt static binaries
paru -S norupo         # build from source
```

or with `pacman`, from the package attached to each release:

```sh
sudo pacman -U norupo-*.pkg.tar.zst
```

### Arch Linux (pacman repository)

The AUR is not a pacman repository, so `pacman -Ss norupo` will never find it.
If you want `pacman -S` and ordinary `pacman -Syu` upgrades with no AUR helper,
add the Norupo repository.

Trust the signing key first — the repository is signed, and `pacman` is
configured below to refuse anything that is not:

```sh
curl -fsSL https://raw.githubusercontent.com/Mahmoud-walid/Norupo-tunnel/main/packaging/pacman/norupo-signing-key.asc \
  | sudo pacman-key --add -
sudo pacman-key --lsign-key B71DFB01B5A3188C8E8D70F2C45F95F418FD0155
```

Then append to `/etc/pacman.conf`:

```ini
[norupo]
SigLevel = Required DatabaseOptional
Server = https://github.com/Mahmoud-walid/Norupo-tunnel/releases/download/repo-$arch
```

```sh
sudo pacman -Sy norupo-bin
```

`x86_64` and `aarch64` are both served; `pacman` substitutes `$arch` itself.

**Any Linux distribution, or macOS:**

```sh
curl -fsSL https://raw.githubusercontent.com/Mahmoud-walid/Norupo-tunnel/main/scripts/install.sh | sh
```

**Windows** (PowerShell):

```powershell
irm https://raw.githubusercontent.com/Mahmoud-walid/Norupo-tunnel/main/scripts/install.ps1 | iex
```

**Docker** — multi-arch images (linux/amd64, linux/arm64) on GHCR:

```sh
docker run --rm ghcr.io/mahmoud-walid/norupo --help    # the agent
docker pull ghcr.io/mahmoud-walid/norupo-server          # the edge
```

For a complete edge with TLS in one command, see [Docker Compose](#docker-compose).

**crates.io** (from the first release published there):

```sh
cargo install norupo norupo-server     # or: cargo binstall norupo
```

**From source** — needs a Rust toolchain, nothing else. `protoc` is vendored by
the build, so there is no system protobuf dependency on any platform:

```sh
cargo install --git https://github.com/Mahmoud-walid/Norupo-tunnel norupo norupo-server
```

## Quick start

Run an edge and an agent on one machine to see the whole path work:

```sh
# 1. Something to tunnel to.
python3 -m http.server 3000

# 2. An edge server. `--allow-anonymous` is development only, and so is
#    running without --tls: see "Running a real edge".
norupo-server \
  --base-domain localhost \
  --public-scheme http \
  --http-addr 127.0.0.1:8080 \
  --control-addr 127.0.0.1:7000 \
  --allow-anonymous

# 3. An agent.
norupo http 3000 --server http://127.0.0.1:7000 --subdomain my-app
#   http://my-app.localhost  ->  127.0.0.1:3000

# 4. A request. (`--resolve` stands in for the wildcard DNS record you would
#    have in a real deployment.)
curl -H 'Host: my-app.localhost' http://127.0.0.1:8080/
```

### Raw TCP

Anything that is not HTTP — Postgres, SSH, Redis, a game server — goes over a
TCP tunnel. The edge publishes TCP tunnels only on ports the operator lists:

```sh
norupo-server ... --tcp-ports 20000-20099

norupo tcp 5432 --server http://127.0.0.1:7000                     # edge picks a port
norupo tcp 5432 --server http://127.0.0.1:7000 --remote-port 20042 # or ask for one
#   tcp://localhost:20042  ->  127.0.0.1:5432

psql -h 127.0.0.1 -p 20042 -U postgres
```

Half-close and server-speaks-first protocols (SSH and SMTP banners, the MySQL
handshake) work as they would on a direct connection.

`norupo doctor` checks that a configured edge is reachable and speaks a
compatible protocol version.

## Running a real edge

### Docker Compose

The fastest path is [`deploy/`](deploy/README.md): a self-contained Compose
stack with built-in TLS and no service outside the file.

```sh
cd deploy && cp .env.example .env    # set NORUPO_TOKEN and NORUPO_BASE_DOMAIN
docker compose up -d
```

The same directory has an offline ACME flow against a local Pebble CA, and a
two-edge cluster behind HAProxy. To run the binary directly instead:

### On a server

1. **DNS.** Point a wildcard record at the edge: `*.tunnel.example.com`, plus
   the bare `tunnel.example.com` that agents dial.
2. **TLS.** Built in — pick one (details below):

   ```sh
   --tls acme --acme-directory https://acme-v02.api.letsencrypt.org/directory  # public CA
   --tls self-signed --tls-dir /var/lib/norupo/tls                              # private CA, no outside dependency
   --tls files --tls-cert fullchain.pem --tls-key privkey.pem                   # bring your own
   ```

3. **Credentials.** Write `/etc/norupo/tokens.json`:

   ```json
   {
     "tok_live_replace_me": {
       "account_id": "acct_ada",
       "display_name": "Ada",
       "reserved_subdomains": ["ada"],
       "custom_domains": ["*.dev.example.com"],
       "limits": { "max_tunnels": 8, "max_concurrent_streams": 512 }
     }
   }
   ```

4. **Start it.** The AUR packages ship a hardened systemd unit:

   ```sh
   sudo systemctl enable --now norupo-server
   ```

Every flag has a matching environment variable — see `norupo-server --help`,
or `packaging/systemd/server.env`.

### TLS

With `--tls` set, the edge terminates TLS itself, on both the public HTTPS
listener (`--https-addr`, default `:8443`; publish it as 443) and the control
plane that agents dial (`norupo --server https://tunnel.example.com:7000`).
There is no reverse proxy to run and no third-party service involved.

| `--tls` | Certificates come from | Clients trust | Needs |
|---------|-----------------------|---------------|-------|
| `acme` | any RFC 8555 CA you name: Let's Encrypt, ZeroSSL, your own step-ca | the CA (public CAs: already trusted) | port 80 reachable by the CA |
| `self-signed` | a private CA the edge creates on first start | `ca.pem` from `--tls-dir` | nothing |
| `files` | your PEM files | whoever issued them | nothing |

In `acme` and `self-signed` modes every hostname gets its own certificate the
first time it is needed — usually before the first visitor, because
registering a tunnel starts issuance in the background. The edge only issues
for its base domain, `--tls-names`, and hostnames a live tunnel has claimed,
so random SNI from scanners cannot spend your CA's rate limits. Certificates
renew automatically at two thirds of their lifetime.

Wildcard certificates need the ACME DNS-01 challenge, which needs your DNS
provider's API; per-host HTTP-01 needs nothing but this edge, which is why it
is the default. If you already have a wildcard certificate, use `files`.

Agents and `norupo doctor` take `--ca-cert ca.pem` for a private CA, and
`--tls-server-name` when they dial an IP address or an internal name.

## Scaling out

Run several edge nodes behind a plain L4 load balancer and give them a shared
routing table:

```sh
norupo-server --redis-url redis://routing.internal:6379 \
              --advertise-addr "$POD_IP:7100" \
              --node-id "$POD_NAME"
```

Claims are atomic and TTL'd, so two agents can never win the same hostname or
TCP port, and
a node that dies frees its routes automatically. A request that lands on the
"wrong" node is handed to the right one over the internal peer listener, which
is why no load-balancer affinity is required. TCP tunnels work the same way:
give every node the same `--tcp-ports`, forward that port range from the load
balancer to all of them, and a connection that lands on the wrong node is
spliced through to the owner.
[docs/SCALING.md](docs/SCALING.md) covers the reasoning, the failure modes and
the path from one node to a very large fleet.

## Repository layout

| Crate | What it is |
|-------|------------|
| [`crates/norupo-proto/proto/norupo/v1/tunnel.proto`](crates/norupo-proto/proto/norupo/v1/tunnel.proto) | The wire contract. Single source of truth. |
| [`crates/norupo-proto`](crates/norupo-proto) | Generated tonic/prost bindings. |
| [`crates/norupo-core`](crates/norupo-core) | Routing keys, the routing table, auth. Transport-agnostic. |
| [`crates/norupo-server`](crates/norupo-server) | The edge: gRPC control plane, public ingress, peer hand-off. |
| [`crates/norupo`](crates/norupo) | The `norupo` agent CLI (also usable as a library). |
| [`deploy/`](deploy) | Docker Compose stacks: single edge, offline ACME, cluster. |
| [`packaging/`](packaging) | systemd unit, AUR and pacman packaging. |

## Development

```sh
cargo test --workspace                      # unit + end-to-end + cross-node
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

The integration suites in `crates/norupo-server/tests/` run a real edge, a real
agent and a real local service over loopback, on ephemeral ports — including a
two-node cluster that exercises cross-node hand-off. CI runs everything on
Linux, macOS and Windows.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how the pieces fit
together, and [CONTRIBUTING.md](CONTRIBUTING.md) before opening a PR. The
[roadmap](ROADMAP.md) lists planned work and a set of good first issues.

## License

Apache-2.0. See [LICENSE](LICENSE).
