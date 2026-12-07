//! Edge server configuration.
//!
//! Everything is settable by CLI flag and by environment variable, because the
//! two deployment shapes we care about are "a binary on a VPS" and "a container
//! in an orchestrator", and those disagree about which one is ergonomic.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use clap::{Parser, ValueEnum};

/// Runtime configuration for `norupo-server`.
#[derive(Debug, Clone, Parser)]
#[command(name = "norupo-server", version, about = "Norupo tunnel edge server")]
pub struct ServerConfig {
    /// Address for the gRPC control plane that agents connect to.
    #[arg(long, env = "NORUPO_CONTROL_ADDR", default_value = "0.0.0.0:7000")]
    pub control_addr: SocketAddr,

    /// Address serving public HTTP traffic.
    #[arg(long, env = "NORUPO_HTTP_ADDR", default_value = "0.0.0.0:8080")]
    pub http_addr: SocketAddr,

    /// Internal address siblings use to hand off requests for tunnels this
    /// node owns. Must be reachable from other edge nodes but NOT from the
    /// public internet.
    #[arg(long, env = "NORUPO_PEER_ADDR", default_value = "0.0.0.0:7100")]
    pub peer_addr: SocketAddr,

    /// Address other nodes should dial to reach this node's peer listener,
    /// e.g. `10.0.3.14:7100`. Defaults to `peer_addr`, which is only correct
    /// when that is already a routable address.
    #[arg(long, env = "NORUPO_ADVERTISE_ADDR")]
    pub advertise_addr: Option<String>,

    /// Base domain under which tunnels are published, e.g. `tunnel.com`.
    #[arg(long, env = "NORUPO_BASE_DOMAIN", default_value = "localhost")]
    pub base_domain: String,

    /// Scheme used when building public URLs shown to users. Set to `http`
    /// for local development without TLS termination.
    #[arg(long, env = "NORUPO_PUBLIC_SCHEME", default_value = "https")]
    pub public_scheme: String,

    /// Redis URL backing the shared routing table. Omit to run single-node
    /// with a process-local table.
    #[arg(long, env = "NORUPO_REDIS_URL")]
    pub redis_url: Option<String>,

    /// Key prefix for routing table entries, so several environments can share
    /// one Redis.
    #[arg(long, env = "NORUPO_REDIS_PREFIX", default_value = "norupo:")]
    pub redis_prefix: String,

    /// Stable identity for this node. Set it to the pod or instance name.
    #[arg(long, env = "NORUPO_NODE_ID")]
    pub node_id: Option<String>,

    /// Accept any agent token. Development only — this lets anyone publish
    /// tunnels through your server.
    #[arg(long, env = "NORUPO_ALLOW_ANONYMOUS")]
    pub allow_anonymous: bool,

    /// Path to a JSON file of `{ "token": { ...principal... } }`.
    #[arg(long, env = "NORUPO_TOKENS_FILE")]
    pub tokens_file: Option<std::path::PathBuf>,

    /// Heartbeat interval in milliseconds. Routing-table TTLs are derived from
    /// this, so lowering it speeds up failover at the cost of Redis traffic.
    #[arg(long, env = "NORUPO_HEARTBEAT_MS", default_value_t = 15_000)]
    pub heartbeat_ms: u64,

    /// How long the edge waits for an agent's response head before giving up
    /// and returning 504.
    #[arg(long, env = "NORUPO_RESPONSE_TIMEOUT_MS", default_value_t = 30_000)]
    pub response_timeout_ms: u64,

    /// Per-stream flow-control window in bytes.
    #[arg(long, env = "NORUPO_WINDOW_BYTES", default_value_t = norupo_proto::DEFAULT_WINDOW)]
    pub window_bytes: u32,

    /// Public ports raw TCP tunnels may use, e.g. `20000-20099` or
    /// `5432,6379,20000-20009`. Every node in a cluster must be given the same
    /// set: each node listens on all of them, so a connection can land on any
    /// node and still be handed to the one holding the agent. Omit to disable
    /// TCP tunnels entirely.
    #[arg(long, env = "NORUPO_TCP_PORTS", value_parser = parse_port_set)]
    pub tcp_ports: Option<PortSet>,

    /// Address the TCP tunnel ports are bound on.
    #[arg(long, env = "NORUPO_TCP_BIND_IP", default_value = "0.0.0.0")]
    pub tcp_bind_ip: IpAddr,

    /// Host shown to users in `tcp://HOST:PORT` URLs. Defaults to the base
    /// domain.
    #[arg(long, env = "NORUPO_TCP_PUBLIC_HOST")]
    pub tcp_public_host: Option<String>,

    /// Built-in TLS for the public HTTPS listener and the control plane.
    ///
    /// * `off` — plain HTTP and plaintext gRPC (terminate TLS elsewhere).
    /// * `files` — serve `--tls-cert`/`--tls-key` (a wildcard certificate
    ///   covers every tunnel).
    /// * `self-signed` — run a private certificate authority and issue a
    ///   certificate per hostname on demand. Clients trust `ca.pem` from
    ///   `--tls-dir`. Needs nothing outside this process.
    /// * `acme` — obtain a certificate per hostname from any RFC 8555 ACME
    ///   server (`--acme-directory`) with the HTTP-01 challenge, served by
    ///   this edge's HTTP listener, which must be reachable on port 80.
    #[arg(long, env = "NORUPO_TLS", value_enum, default_value_t = TlsMode::Off)]
    pub tls: TlsMode,

    /// Address of the public HTTPS listener, used when `--tls` is not `off`.
    #[arg(long, env = "NORUPO_HTTPS_ADDR", default_value = "0.0.0.0:8443")]
    pub https_addr: SocketAddr,

    /// PEM certificate chain for `--tls files`.
    #[arg(long, env = "NORUPO_TLS_CERT")]
    pub tls_cert: Option<std::path::PathBuf>,

    /// PEM private key for `--tls files`.
    #[arg(long, env = "NORUPO_TLS_KEY")]
    pub tls_key: Option<std::path::PathBuf>,

    /// Directory for TLS state: the private CA (`ca.pem` is the one to hand
    /// to clients), the ACME account and issued certificates. Without it,
    /// that state lives in memory and is regenerated on every restart. With
    /// `--redis-url`, certificates and the account are shared through Redis
    /// instead, so every node can serve them.
    #[arg(long, env = "NORUPO_TLS_DIR")]
    pub tls_dir: Option<std::path::PathBuf>,

    /// Extra hostnames this edge always holds a certificate for, beyond the
    /// base domain and live tunnels — e.g. the name agents dial for the
    /// control plane if it is not the base domain. Comma separated.
    #[arg(long, env = "NORUPO_TLS_NAMES", value_delimiter = ',')]
    pub tls_names: Vec<String>,

    /// Redirect plain-HTTP public requests to HTTPS (ACME challenges are
    /// still answered over HTTP).
    #[arg(long, env = "NORUPO_HTTPS_REDIRECT")]
    pub https_redirect: bool,

    /// ACME directory URL, e.g. Let's Encrypt
    /// `https://acme-v02.api.letsencrypt.org/directory`, a private step-ca,
    /// or Pebble in tests. Required for `--tls acme`; there is deliberately
    /// no default provider.
    #[arg(long, env = "NORUPO_ACME_DIRECTORY")]
    pub acme_directory: Option<String>,

    /// Contact email registered with the ACME account.
    #[arg(long, env = "NORUPO_ACME_EMAIL")]
    pub acme_email: Option<String>,

    /// Extra root certificate (PEM) to trust when talking to the ACME server
    /// itself — for a private CA such as step-ca, or Pebble.
    #[arg(long, env = "NORUPO_ACME_CA_ROOT")]
    pub acme_ca_root: Option<std::path::PathBuf>,

    /// Log filter, e.g. `info` or `norupo_server=debug,tower=warn`.
    #[arg(long, env = "NORUPO_LOG", default_value = "info")]
    pub log: String,

    /// Probe a running edge's `/__norupo/healthz` on `--peer-addr` and exit
    /// 0 if it answers 200, 1 otherwise. Meant for container health checks,
    /// where the image has no shell or curl.
    #[arg(long)]
    pub healthcheck: bool,
}

/// How the edge terminates TLS. See `--tls`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TlsMode {
    Off,
    Files,
    SelfSigned,
    Acme,
}

/// A set of TCP ports, kept sorted and de-duplicated.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PortSet(Vec<u16>);

impl PortSet {
    /// Builds a set from any list of ports.
    #[must_use]
    pub fn new(ports: impl IntoIterator<Item = u16>) -> Self {
        let mut ports: Vec<u16> = ports.into_iter().collect();
        ports.sort_unstable();
        ports.dedup();
        Self(ports)
    }

    #[must_use]
    pub fn contains(&self, port: u16) -> bool {
        self.0.binary_search(&port).is_ok()
    }

    #[must_use]
    pub fn ports(&self) -> &[u16] {
        &self.0
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Largest set we accept. Every port is a listening socket on every node, so a
/// typo like `1-65535` must fail loudly instead of exhausting file descriptors.
pub const MAX_TCP_PORTS: usize = 10_000;

/// Parses `20000-20099`, `5432`, or a comma-separated mix of both.
///
/// # Errors
/// Returns a message for malformed entries, port 0, reversed ranges, or a set
/// larger than [`MAX_TCP_PORTS`].
pub fn parse_port_set(raw: &str) -> Result<PortSet, String> {
    let mut ports = Vec::new();
    for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (lo, hi) = match part.split_once('-') {
            Some((lo, hi)) => (parse_port(lo)?, parse_port(hi)?),
            None => {
                let port = parse_port(part)?;
                (port, port)
            }
        };
        if lo > hi {
            return Err(format!("port range `{part}` is reversed"));
        }
        if ports.len() + usize::from(hi - lo) + 1 > MAX_TCP_PORTS {
            return Err(format!(
                "at most {MAX_TCP_PORTS} TCP ports may be configured"
            ));
        }
        ports.extend(lo..=hi);
    }
    if ports.is_empty() {
        return Err("no TCP ports given".into());
    }
    Ok(PortSet::new(ports))
}

fn parse_port(raw: &str) -> Result<u16, String> {
    match raw.trim().parse::<u16>() {
        Ok(0) => Err("port 0 cannot be published".into()),
        Ok(port) => Ok(port),
        Err(_) => Err(format!("`{raw}` is not a port number")),
    }
}

impl ServerConfig {
    #[must_use]
    pub fn heartbeat(&self) -> Duration {
        Duration::from_millis(self.heartbeat_ms)
    }

    /// TTL written into the routing table.
    ///
    /// Three missed heartbeats before a route is considered dead: tight enough
    /// that failover is measured in seconds, loose enough that one slow Redis
    /// round-trip does not evict a perfectly healthy tunnel.
    #[must_use]
    pub fn route_ttl(&self) -> Duration {
        self.heartbeat() * 3
    }

    #[must_use]
    pub fn response_timeout(&self) -> Duration {
        Duration::from_millis(self.response_timeout_ms)
    }

    /// Address this node advertises to its siblings.
    #[must_use]
    pub fn advertised_peer_addr(&self) -> String {
        self.advertise_addr
            .clone()
            .unwrap_or_else(|| self.peer_addr.to_string())
    }

    /// Builds the URL shown to the user for a TCP tunnel.
    #[must_use]
    pub fn tcp_public_url(&self, port: u16) -> String {
        let host = self.tcp_public_host.as_deref().unwrap_or(&self.base_domain);
        format!("tcp://{host}:{port}")
    }

    /// Builds the URL shown to the user for a tunnel host.
    #[must_use]
    pub fn public_url(&self, host: &str) -> String {
        format!("{}://{}", self.public_scheme, host)
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        // `clap` derives defaults from the attributes above; parsing an empty
        // argv is the single source of truth for them.
        Self::parse_from(["norupo-server"])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ttl_is_three_heartbeats() {
        let cfg = ServerConfig {
            heartbeat_ms: 1000,
            ..Default::default()
        };
        assert_eq!(cfg.route_ttl(), Duration::from_millis(3000));
    }

    #[test]
    fn advertise_addr_falls_back_to_the_peer_listener() {
        let cfg = ServerConfig::default();
        assert_eq!(cfg.advertised_peer_addr(), cfg.peer_addr.to_string());

        let cfg = ServerConfig {
            advertise_addr: Some("10.0.0.7:7100".into()),
            ..Default::default()
        };
        assert_eq!(cfg.advertised_peer_addr(), "10.0.0.7:7100");
    }

    #[test]
    fn public_urls_respect_the_configured_scheme() {
        let cfg = ServerConfig {
            public_scheme: "http".into(),
            ..Default::default()
        };
        assert_eq!(cfg.public_url("a.localhost"), "http://a.localhost");
    }

    #[test]
    fn port_sets_accept_ranges_lists_and_mixes() {
        assert_eq!(
            parse_port_set("20000-20002").unwrap().ports(),
            [20000, 20001, 20002]
        );
        assert_eq!(parse_port_set("5432").unwrap().ports(), [5432]);
        let mixed = parse_port_set("6379, 20000-20001,5432,6379").unwrap();
        assert_eq!(mixed.ports(), [5432, 6379, 20000, 20001]);
        assert!(mixed.contains(6379));
        assert!(!mixed.contains(6380));
    }

    #[test]
    fn port_sets_reject_nonsense() {
        assert!(parse_port_set("").is_err());
        assert!(parse_port_set("0").is_err());
        assert!(parse_port_set("20010-20000").is_err());
        assert!(parse_port_set("http").is_err());
        assert!(parse_port_set("70000").is_err());
        assert!(
            parse_port_set("1-65535").is_err(),
            "a fat-fingered range must not bind every port"
        );
    }

    #[test]
    fn tcp_urls_use_the_public_host_when_set() {
        let mut cfg = ServerConfig {
            base_domain: "tunnel.com".into(),
            ..Default::default()
        };
        assert_eq!(cfg.tcp_public_url(20000), "tcp://tunnel.com:20000");
        cfg.tcp_public_host = Some("tcp.tunnel.com".into());
        assert_eq!(cfg.tcp_public_url(20000), "tcp://tcp.tunnel.com:20000");
    }

    #[test]
    fn tls_flags_parse() {
        let cfg = ServerConfig::parse_from([
            "norupo-server",
            "--tls",
            "self-signed",
            "--tls-names",
            "edge.example.com,ctl.example.com",
        ]);
        assert_eq!(cfg.tls, TlsMode::SelfSigned);
        assert_eq!(cfg.tls_names, ["edge.example.com", "ctl.example.com"]);
        assert_eq!(ServerConfig::default().tls, TlsMode::Off);
    }

    #[test]
    fn cli_parsing_accepts_the_documented_flags() {
        let cfg = ServerConfig::parse_from([
            "norupo-server",
            "--http-addr",
            "127.0.0.1:9000",
            "--base-domain",
            "tunnel.com",
            "--redis-url",
            "redis://127.0.0.1:6379",
        ]);
        assert_eq!(cfg.http_addr.port(), 9000);
        assert_eq!(cfg.base_domain, "tunnel.com");
        assert_eq!(cfg.redis_url.as_deref(), Some("redis://127.0.0.1:6379"));
    }
}
