//! ACME, for real: the edge obtains certificates from Pebble — Let's Encrypt's
//! RFC 8555 test server — over the HTTP-01 challenge, and serves them.
//!
//! Pebble is a separate binary, so this suite runs only when it is installed:
//!
//! ```sh
//! go install github.com/letsencrypt/pebble/v2/cmd/pebble@latest
//! go install github.com/letsencrypt/pebble/v2/cmd/pebble-challtestsrv@latest
//! NORUPO_PEBBLE_BIN=$(go env GOPATH)/bin/pebble \
//! NORUPO_CHALLTESTSRV_BIN=$(go env GOPATH)/bin/pebble-challtestsrv \
//!   cargo test -p norupo-server --test acme_pebble
//! ```
//!
//! Without them the tests print why and pass, so a contributor without Go is
//! not blocked. CI installs both and runs the suite.
//!
//! The topology: `pebble-challtestsrv` is the DNS server Pebble uses, and it
//! answers every name with 127.0.0.1. So when Pebble validates
//! `http://my-app.example.test:PORT/.well-known/acme-challenge/...`, the
//! request reaches this edge's HTTP listener — exactly what happens in a
//! production deployment with a wildcard DNS record.

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use bytes::Bytes;
use http::StatusCode;
use norupo::{AgentOptions, TunnelProtocol};
use norupo_server::config::TlsMode;
use norupo_server::{start, RunningServer, ServerConfig};
use support::{free_ports, https_get, start_agent_with, start_local_app};

/// Kills a helper process when the test ends, pass or fail.
struct Helper(Child);

impl Drop for Helper {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A running Pebble plus what clients need to talk to it.
struct Pebble {
    _dns: Helper,
    _pebble: Helper,
    directory: String,
    /// The CA Pebble's own HTTPS API is signed by (ours, generated here).
    api_ca: PathBuf,
    management: SocketAddr,
    /// The edge's HTTP listener must bind this: Pebble validates HTTP-01 on it.
    http_port: u16,
}

fn binaries() -> Option<(PathBuf, PathBuf)> {
    let pebble = std::env::var_os("NORUPO_PEBBLE_BIN")?;
    let dns = std::env::var_os("NORUPO_CHALLTESTSRV_BIN")?;
    Some((pebble.into(), dns.into()))
}

async fn wait_for_port(addr: SocketAddr) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::net::TcpStream::connect(addr).await.is_err() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{addr} never came up"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn start_pebble(dir: &Path) -> Option<Pebble> {
    let Some((pebble_bin, dns_bin)) = binaries() else {
        eprintln!(
            "skipping: set NORUPO_PEBBLE_BIN and NORUPO_CHALLTESTSRV_BIN to run the ACME suite"
        );
        return None;
    };

    let ports = free_ports("127.0.0.1", 5).await;
    let (dns_port, dns_mgmt, acme_port, acme_mgmt, http_port) =
        (ports[0], ports[1], ports[2], ports[3], ports[4]);

    // Pebble's own API certificate, from a throwaway CA the edge is told to
    // trust with --acme-ca-root.
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::default();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();
    let api_key = rcgen::KeyPair::generate().unwrap();
    let api_cert = rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()])
        .unwrap()
        .signed_by(&api_key, &ca)
        .unwrap();
    let api_ca = dir.join("pebble-api-ca.pem");
    std::fs::write(&api_ca, ca.pem()).unwrap();
    std::fs::write(dir.join("pebble-api.pem"), api_cert.pem()).unwrap();
    std::fs::write(dir.join("pebble-api.key"), api_key.serialize_pem()).unwrap();

    let config = serde_json::json!({
        "pebble": {
            "listenAddress": format!("127.0.0.1:{acme_port}"),
            "managementListenAddress": format!("127.0.0.1:{acme_mgmt}"),
            "certificate": dir.join("pebble-api.pem"),
            "privateKey": dir.join("pebble-api.key"),
            "httpPort": http_port,
            "tlsPort": 1,
            "ocspResponderURL": "",
            "externalAccountBindingRequired": false
        }
    });
    let config_path = dir.join("pebble.json");
    std::fs::write(&config_path, config.to_string()).unwrap();

    let dns = Helper(
        Command::new(dns_bin)
            .args([
                "-dnsserver",
                &format!("127.0.0.1:{dns_port}"),
                "-management",
                &format!("127.0.0.1:{dns_mgmt}"),
                "-defaultIPv4",
                "127.0.0.1",
                "-defaultIPv6",
                "",
                "-http01",
                "",
                "-https01",
                "",
                "-tlsalpn01",
                "",
                "-doh",
                "",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start pebble-challtestsrv"),
    );
    wait_for_port(format!("127.0.0.1:{dns_mgmt}").parse().unwrap()).await;

    let pebble = Helper(
        Command::new(pebble_bin)
            .args([
                "-config",
                config_path.to_str().unwrap(),
                "-dnsserver",
                &format!("127.0.0.1:{dns_port}"),
            ])
            // Validate immediately instead of after Pebble's random sleep,
            // and never reject a nonce on purpose: this suite tests the edge,
            // not the ACME client's retry logic.
            .env("PEBBLE_VA_NOSLEEP", "1")
            .env("PEBBLE_WFE_NONCEREJECT", "0")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start pebble"),
    );
    let acme_addr: SocketAddr = format!("127.0.0.1:{acme_port}").parse().unwrap();
    wait_for_port(acme_addr).await;

    Some(Pebble {
        _dns: dns,
        _pebble: pebble,
        directory: format!("https://127.0.0.1:{acme_port}/dir"),
        api_ca,
        management: format!("127.0.0.1:{acme_mgmt}").parse().unwrap(),
        http_port,
    })
}

impl Pebble {
    /// The root Pebble signs issued certificates with. Pebble generates a new
    /// one every run and publishes it on its management API.
    async fn issuing_root(&self) -> Vec<u8> {
        let api_ca = std::fs::read(&self.api_ca).unwrap();
        let response = https_get(self.management, "localhost", &api_ca, "/roots/0")
            .await
            .expect("fetch Pebble's root");
        assert_eq!(response.status, StatusCode::OK);
        response.body.to_vec()
    }
}

async fn start_acme_edge(pebble: &Pebble, dir: &Path) -> RunningServer {
    let config = ServerConfig {
        control_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: format!("127.0.0.1:{}", pebble.http_port).parse().unwrap(),
        https_addr: "127.0.0.1:0".parse().unwrap(),
        peer_addr: "127.0.0.1:0".parse().unwrap(),
        base_domain: "example.test".into(),
        public_scheme: "https".into(),
        allow_anonymous: true,
        heartbeat_ms: 1_000,
        response_timeout_ms: 5_000,
        tls: TlsMode::Acme,
        tls_dir: Some(dir.join("edge-tls")),
        acme_directory: Some(pebble.directory.clone()),
        acme_email: Some("ops@example.test".into()),
        acme_ca_root: Some(pebble.api_ca.clone()),
        ..ServerConfig::default()
    };
    start(config).await.expect("edge with ACME")
}

#[tokio::test]
async fn a_tunnel_gets_a_certificate_from_an_acme_server() {
    let dir = tempfile::tempdir().unwrap();
    let Some(pebble) = start_pebble(dir.path()).await else {
        return;
    };
    let edge = start_acme_edge(&pebble, dir.path()).await;
    let root = pebble.issuing_root().await;
    let root_path = dir.path().join("pebble-root.pem");
    std::fs::write(&root_path, &root).unwrap();

    // The agent dials the control plane by IP and verifies the base domain's
    // ACME certificate - which the edge has to obtain on this very handshake.
    let app = start_local_app().await;
    let agent = start_agent_with(
        &edge,
        AgentOptions {
            protocol: TunnelProtocol::Http,
            remote_port: None,
            server: format!("https://127.0.0.1:{}", edge.control_addr.port()),
            token: "test-token".into(),
            forward_addr: app.addr.to_string(),
            subdomain: Some("acme-app".into()),
            domain: None,
            rewrite_host: false,
            max_retries: 3,
            ca_cert: Some(root_path),
            tls_server_name: Some("example.test".into()),
        },
    )
    .await
    .expect("agent over an ACME-issued control-plane certificate");
    assert_eq!(agent.public_url, "https://acme-app.example.test");

    // The tunnel's own certificate, ordered when the tunnel registered.
    let response = https_get(
        edge.https_addr.unwrap(),
        "acme-app.example.test",
        &root,
        "/",
    )
    .await
    .expect("HTTPS with a certificate Pebble issued");
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body, Bytes::from_static(b"hello from local"));

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn issued_certificates_and_the_account_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let Some(pebble) = start_pebble(dir.path()).await else {
        return;
    };

    let edge = start_acme_edge(&pebble, dir.path()).await;
    let root = pebble.issuing_root().await;
    // The base domain is always eligible; this handshake orders it.
    let before = presented_leaf(&edge, &root).await;
    edge.shutdown().await;

    let stored = std::fs::read_dir(dir.path().join("edge-tls"))
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert!(
        stored.iter().any(|f| f.starts_with("cert%3aexample.test")),
        "certificate persisted: {stored:?}"
    );
    assert!(
        stored.iter().any(|f| f.starts_with("acme-account")),
        "account persisted: {stored:?}"
    );

    // A restarted edge serves the stored certificate rather than ordering a
    // new one: byte-for-byte the same leaf.
    let edge = start_acme_edge(&pebble, dir.path()).await;
    let after = presented_leaf(&edge, &root).await;
    assert_eq!(before, after, "a restart must not re-issue");
    edge.shutdown().await;
}

/// The leaf certificate the edge presents for the base domain.
async fn presented_leaf(edge: &RunningServer, root: &[u8]) -> Vec<u8> {
    let stream = support::tls_connect(
        edge.https_addr.unwrap(),
        "example.test",
        root,
        &[b"http/1.1"],
    )
    .await
    .expect("verified handshake");
    let (_, connection) = stream.get_ref();
    connection
        .peer_certificates()
        .and_then(|chain| chain.first())
        .expect("a leaf certificate")
        .to_vec()
}
