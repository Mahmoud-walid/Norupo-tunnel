# Deploying Norupo with Docker

Everything in this directory is self-contained: the edge terminates TLS
itself, so there is no reverse proxy, no DNS-provider API and no external
certificate authority to configure. You need Docker with Compose v2.23 or
newer.

| File | What it runs |
| --- | --- |
| `compose.yml` | One edge. HTTPS, the gRPC control plane and raw TCP tunnels, with certificates from a private CA inside the edge (default) or from any ACME CA. |
| `compose.local-acme.yml` | Override that adds Pebble, an RFC 8555 test CA, so the full ACME flow runs offline. |
| `compose.cluster.yml` | Two edges sharing a Redis routing table behind HAProxy (plain L4), to see horizontal scaling on one machine. |

The images are static binaries on a distroless base, running as an
unprivileged user:

- `ghcr.io/mahmoud-walid/norupo-server`: the edge.
- `ghcr.io/mahmoud-walid/norupo`: the agent.

Both are published for linux/amd64 and linux/arm64 on every release. To build
from source instead, run `docker compose build` and set
`NORUPO_IMAGE=norupo-server:dev` in `.env`.

## One edge

```sh
cd deploy
cp .env.example .env
# edit .env: set NORUPO_TOKEN (openssl rand -hex 24) and NORUPO_BASE_DOMAIN
docker compose up -d
docker compose ps        # STATUS shows (healthy) once the edge is up
```

Before going public, point DNS at the host: an `A` record for the base domain
and a wildcard `*.` record under it. Open ports 80, 443 and 7000, plus the TCP
range (20000–20019 by default).

### Trusting the private CA (default, `NORUPO_TLS=self-signed`)

The edge creates a certificate authority on first start and keeps it in the
`edge-state` volume, so it survives restarts and upgrades. Each hostname gets
its own certificate from that CA on demand. Copy the root out once:

```sh
docker compose cp edge:/var/lib/norupo/tls/ca.pem ./ca.pem
```

Then point agents at it:

```sh
norupo http 3000 --server https://tunnel.example.com:7000 \
  --token "$NORUPO_TOKEN" --ca-cert ca.pem --subdomain myapp
# https://myapp.tunnel.example.com  ->  127.0.0.1:3000

norupo tcp 5432 --server https://tunnel.example.com:7000 \
  --token "$NORUPO_TOKEN" --ca-cert ca.pem
# tcp://tunnel.example.com:20004  ->  127.0.0.1:5432
```

Visitors' browsers trust the tunnel only if `ca.pem` is installed on their
machines. That suits teams, labs and internal services. For public visitors,
use ACME.

### Publicly trusted certificates (`NORUPO_TLS=acme`)

Set these in `.env`:

```ini
NORUPO_TLS=acme
NORUPO_ACME_DIRECTORY=https://acme-v02.api.letsencrypt.org/directory
NORUPO_ACME_EMAIL=ops@example.com
NORUPO_HTTPS_REDIRECT=true
```

Any RFC 8555 CA works: a public one, or a private one such as `step-ca`.
The edge answers the HTTP-01 challenge on port 80 itself and issues
a certificate per hostname the first time someone connects to it. It only
issues for the base domain, `NORUPO_TLS_NAMES` and hostnames with a live
tunnel, so strangers cannot make it burn through the CA's rate limits.
Certificates renew at two thirds of their lifetime.

Agents then need no `--ca-cert`.

## The ACME flow, offline

```sh
docker compose -f compose.yml -f compose.local-acme.yml up -d
curl -k https://localhost:15000/roots/0 > pebble-root.pem
norupo http 3000 --server https://localhost:7000 --tls-server-name norupo.test \
  --token "$NORUPO_TOKEN" --ca-cert pebble-root.pem --subdomain demo
curl --cacert pebble-root.pem --resolve demo.norupo.test:443:127.0.0.1 https://demo.norupo.test/
```

Pebble issues real ACME certificates through the same code path as
production. `pebble-challtestsrv` resolves every name to the edge so Pebble
can validate it. Pebble generates a new root on every start, so fetch
`pebble-root.pem` again after a restart.

## A cluster

```sh
docker compose -f compose.cluster.yml up -d
```

Both edges share Redis, which holds three things: the routing table, the
private CA and the issued certificates. An agent connects to whichever edge
HAProxy picks, and a visitor can land on either one; the other edge hands the
connection across the peer link, for HTTP, HTTPS and TCP alike. Restarting an
edge releases its tunnels immediately, so its agents re-register on the
surviving edge within seconds.

In production, run one edge per machine with the same environment, a shared
Redis, and `NORUPO_ADVERTISE_ADDR` set to an address the other edges can
reach on port 7100. Keep port 7100 off the public internet. Any L4 load
balancer works in front, including DNS round-robin.

## Operations

- **Health:** the image has a `HEALTHCHECK`. Load balancers can probe
  `GET /__norupo/healthz` on port 80, which is never redirected.
- **Logs:** run `docker compose logs -f edge`. Set `NORUPO_LOG=debug` in `.env` for more.
- **Users:** to add more, mount a `tokens.json` of your own in place of the
  generated one. The format is in
  [`crates/norupo-server/src/tokens.rs`](../crates/norupo-server/src/tokens.rs).
- **Upgrades:** run `docker compose pull && docker compose up -d`. On `SIGTERM`
  the edge releases its tunnels, closes agent sessions and exits within 8
  seconds. Agents reconnect on their own.
- **Ports:** the container listens on 8080, 8443, 7000 and 7100 so it can run
  without root. Compose maps them to 80, 443 and 7000 on the host.
