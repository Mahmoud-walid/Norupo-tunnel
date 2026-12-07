//! Built-in TLS, end to end: the public HTTPS listener and the control plane,
//! with certificates from the edge's private CA or from files.
//!
//! Every client here verifies the certificate chain and hostname against an
//! explicit root, exactly as a browser or the `norupo` CLI would. Nothing is
//! accepted "insecurely".

mod support;

use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use http::StatusCode;
use norupo::{AgentOptions, TunnelProtocol};
use norupo_core::kv::{MemoryKv, SharedKv};
use norupo_core::registry::{MemoryRegistry, SharedRegistry};
use norupo_server::config::TlsMode;
use norupo_server::{start, start_with_stores, RunningServer, ServerConfig};
use support::{
    https2_get, https_get, public_request, start_agent_with, start_local_app, tls_connect,
};

fn tls_config(mode: TlsMode, dir: &Path) -> ServerConfig {
    ServerConfig {
        control_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
        https_addr: "127.0.0.1:0".parse().unwrap(),
        peer_addr: "127.0.0.1:0".parse().unwrap(),
        base_domain: "localhost".into(),
        public_scheme: "https".into(),
        allow_anonymous: true,
        heartbeat_ms: 1_000,
        response_timeout_ms: 5_000,
        tls: mode,
        tls_dir: Some(dir.to_path_buf()),
        ..ServerConfig::default()
    }
}

fn ca_of(edge: &RunningServer) -> Vec<u8> {
    edge.state
        .tls
        .as_ref()
        .and_then(|t| t.ca_pem())
        .expect("self-signed edge has a CA")
        .as_bytes()
        .to_vec()
}

/// An agent that dials the control plane over TLS, trusting `ca_path`.
async fn start_tls_agent(
    edge: &RunningServer,
    target: std::net::SocketAddr,
    subdomain: &str,
    ca_path: Option<&Path>,
    max_retries: u32,
) -> Result<support::RunningAgent, String> {
    start_agent_with(
        edge,
        AgentOptions {
            protocol: TunnelProtocol::Http,
            remote_port: None,
            // `localhost` is the base domain, so the edge holds its certificate.
            server: format!("https://localhost:{}", edge.control_addr.port()),
            token: "test-token".into(),
            forward_addr: target.to_string(),
            subdomain: Some(subdomain.into()),
            domain: None,
            rewrite_host: false,
            max_retries,
            ca_cert: ca_path.map(Path::to_path_buf),
            tls_server_name: None,
        },
    )
    .await
}

#[tokio::test]
async fn a_tunnel_is_served_over_https_with_a_certificate_from_the_private_ca() {
    let dir = tempfile::tempdir().unwrap();
    let app = start_local_app().await;
    let edge = start(tls_config(TlsMode::SelfSigned, dir.path()))
        .await
        .expect("edge");

    let ca_path = dir.path().join("ca.pem");
    let agent = start_tls_agent(&edge, app.addr, "secure-app", Some(&ca_path), 3)
        .await
        .expect("tunnel");
    assert_eq!(agent.public_url, "https://secure-app.localhost");

    let response = https_get(
        edge.https_addr.unwrap(),
        "secure-app.localhost",
        &ca_of(&edge),
        "/",
    )
    .await
    .expect("verified HTTPS request");
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body, Bytes::from_static(b"hello from local"));

    // The CA clients are told to trust is on disk where the docs say.
    let on_disk = std::fs::read(dir.path().join("ca.pem")).unwrap();
    assert_eq!(on_disk, ca_of(&edge));

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn the_agent_reaches_the_control_plane_over_tls() {
    let dir = tempfile::tempdir().unwrap();
    let app = start_local_app().await;
    let edge = start(tls_config(TlsMode::SelfSigned, dir.path()))
        .await
        .expect("edge");

    let ca_path = dir.path().join("ca.pem");
    let agent = start_tls_agent(&edge, app.addr, "via-tls", Some(&ca_path), 3)
        .await
        .expect("an agent trusting ca.pem connects over TLS");

    let response = https_get(edge.https_addr.unwrap(), &agent.host, &ca_of(&edge), "/")
        .await
        .expect("HTTPS request");
    assert_eq!(response.status, StatusCode::OK);

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn an_agent_that_does_not_trust_the_ca_cannot_connect() {
    let dir = tempfile::tempdir().unwrap();
    let app = start_local_app().await;
    let edge = start(tls_config(TlsMode::SelfSigned, dir.path()))
        .await
        .expect("edge");

    let result = start_tls_agent(&edge, app.addr, "untrusted", None, 1).await;
    assert!(
        result.is_err(),
        "an unverifiable edge must not be accepted silently"
    );

    edge.shutdown().await;
}

#[tokio::test]
async fn a_hostname_without_a_tunnel_gets_no_certificate() {
    // Otherwise any scanner could make the edge mint (or, with ACME, order)
    // a certificate for every name it cares to send.
    let dir = tempfile::tempdir().unwrap();
    let edge = start(tls_config(TlsMode::SelfSigned, dir.path()))
        .await
        .expect("edge");

    let result = tls_connect(
        edge.https_addr.unwrap(),
        "nobody-here.localhost",
        &ca_of(&edge),
        &[b"http/1.1"],
    )
    .await;
    assert!(result.is_err(), "handshake for an unclaimed name must fail");

    // The base domain itself is always servable.
    tls_connect(
        edge.https_addr.unwrap(),
        "localhost",
        &ca_of(&edge),
        &[b"http/1.1"],
    )
    .await
    .expect("base domain handshake");

    edge.shutdown().await;
}

#[tokio::test]
async fn the_ca_and_certificates_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let first = start(tls_config(TlsMode::SelfSigned, dir.path()))
        .await
        .expect("edge");
    let ca_before = ca_of(&first);
    first.shutdown().await;

    let second = start(tls_config(TlsMode::SelfSigned, dir.path()))
        .await
        .expect("edge");
    assert_eq!(
        ca_of(&second),
        ca_before,
        "clients must not have to re-trust a new CA after every restart"
    );
    second.shutdown().await;
}

#[tokio::test]
async fn a_certificate_from_files_is_served_for_every_tunnel() {
    // A wildcard certificate from the operator's own CA.
    let dir = tempfile::tempdir().unwrap();
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::default();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    // `localhost` too: the agent dials the control plane by that name.
    let leaf = rcgen::CertificateParams::new(vec![
        "*.tunnel.test".into(),
        "tunnel.test".into(),
        "localhost".into(),
    ])
    .unwrap()
    .signed_by(&leaf_key, &ca)
    .unwrap();
    std::fs::write(dir.path().join("cert.pem"), leaf.pem()).unwrap();
    std::fs::write(dir.path().join("key.pem"), leaf_key.serialize_pem()).unwrap();
    let ca_path = dir.path().join("operator-ca.pem");
    std::fs::write(&ca_path, ca.pem()).unwrap();

    let app = start_local_app().await;
    let mut config = tls_config(TlsMode::Files, dir.path());
    config.base_domain = "tunnel.test".into();
    config.tls_cert = Some(dir.path().join("cert.pem"));
    config.tls_key = Some(dir.path().join("key.pem"));
    let edge = start(config).await.expect("edge");

    let agent = start_tls_agent(&edge, app.addr, "files", Some(&ca_path), 3)
        .await
        .expect("tunnel");
    let response = https_get(
        edge.https_addr.unwrap(),
        "files.tunnel.test",
        ca.pem().as_bytes(),
        "/",
    )
    .await
    .expect("verified against the operator's CA");
    assert_eq!(response.status, StatusCode::OK);

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn plain_http_is_redirected_to_https_when_asked() {
    let dir = tempfile::tempdir().unwrap();
    let app = start_local_app().await;
    let mut config = tls_config(TlsMode::SelfSigned, dir.path());
    config.https_redirect = true;
    let edge = start(config).await.expect("edge");
    let ca_path = dir.path().join("ca.pem");
    let agent = start_tls_agent(&edge, app.addr, "redirected", Some(&ca_path), 3)
        .await
        .expect("tunnel");

    let response = public_request(&edge, &agent.host, "POST", "/a/b?c=1", Bytes::new()).await;
    assert_eq!(response.status, StatusCode::PERMANENT_REDIRECT);
    assert_eq!(
        response.headers.get("location").unwrap(),
        "https://redirected.localhost/a/b?c=1"
    );

    agent.stop();
    edge.shutdown().await;
}

#[tokio::test]
async fn any_node_can_serve_https_for_a_tunnel_held_by_another() {
    // Two nodes, one routing table, one shared TLS store - the in-process
    // stand-in for a fleet on one Redis. The agent is on node A; the HTTPS
    // connection lands on node B, which must present a certificate chaining
    // to the same CA and hand the request across.
    let registry: SharedRegistry = Arc::new(MemoryRegistry::new());
    let shared: SharedKv = Arc::new(MemoryKv::new());
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();

    let mut config_a = tls_config(TlsMode::SelfSigned, dir_a.path());
    config_a.node_id = Some("node_a".into());
    let mut config_b = tls_config(TlsMode::SelfSigned, dir_b.path());
    config_b.node_id = Some("node_b".into());
    let node_a = start_with_stores(config_a, Arc::clone(&registry), Some(Arc::clone(&shared)))
        .await
        .expect("node a");
    let node_b = start_with_stores(config_b, Arc::clone(&registry), Some(Arc::clone(&shared)))
        .await
        .expect("node b");
    assert_eq!(
        ca_of(&node_a),
        ca_of(&node_b),
        "one CA for the whole cluster"
    );

    let app = start_local_app().await;
    let ca_path = dir_a.path().join("ca.pem");
    let agent = start_tls_agent(&node_a, app.addr, "cluster-tls", Some(&ca_path), 3)
        .await
        .expect("tunnel");

    let response = https_get(
        node_b.https_addr.unwrap(),
        "cluster-tls.localhost",
        &ca_of(&node_a),
        "/",
    )
    .await
    .expect("node B serves the tunnel over HTTPS");
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body, Bytes::from_static(b"hello from local"));

    // Browsers negotiate HTTP/2; the hand-off to node A is HTTP/1.1, so node
    // B has to translate rather than fail the request with a 502.
    let response = https2_get(
        node_b.https_addr.unwrap(),
        "cluster-tls.localhost",
        &ca_of(&node_a),
        "/",
    )
    .await
    .expect("node B serves the tunnel over HTTPS with HTTP/2");
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body, Bytes::from_static(b"hello from local"));

    agent.stop();
    node_a.shutdown().await;
    node_b.shutdown().await;
}
