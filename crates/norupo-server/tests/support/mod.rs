//! Shared fixtures for the end-to-end tests.
//!
//! Every helper binds on port 0 and reports the address it got, so the suite
//! can run in parallel (and in CI, alongside anything else) without fixed-port
//! collisions.

#![allow(dead_code)]

use std::convert::Infallible;
use std::net::SocketAddr;

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ConnBuilder;
use norupo::{AgentEvent, AgentOptions, TunnelProtocol};
use norupo_server::config::PortSet;
use norupo_server::{start, RunningServer, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

/// How long a test waits for a tunnel to come online before failing.
pub const READY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// A local "user application" the agent forwards to.
pub struct LocalApp {
    pub addr: SocketAddr,
}

/// Starts a local HTTP app that echoes what it was asked.
///
/// Routes:
/// * `GET  /`        -> `200 hello from local`
/// * `POST /echo`    -> `200` with the request body echoed back
/// * `GET  /big/:n`  -> `200` with `n` bytes of payload
/// * `GET  /headers` -> `200` with two `Set-Cookie` headers
/// * `GET  /teapot`  -> `418`
pub async fn start_local_app() -> LocalApp {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local app");
    let addr = listener.local_addr().expect("local app addr");

    tokio::spawn(async move {
        let builder = ConnBuilder::new(TokioExecutor::new());
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let builder = builder.clone();
            tokio::spawn(async move {
                let _ = builder
                    .serve_connection(TokioIo::new(stream), service_fn(local_app_handler))
                    .await;
            });
        }
    });

    LocalApp { addr }
}

async fn local_app_handler(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    let forwarded_host = req
        .headers()
        .get("x-forwarded-host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    let response = match (method.as_str(), path.as_str()) {
        ("GET", "/") => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/plain")
            .header("x-app", "local")
            .body(Full::new(Bytes::from_static(b"hello from local")))
            .unwrap(),

        ("POST", "/echo") => {
            let body = req
                .into_body()
                .collect()
                .await
                .map(|c| c.to_bytes())
                .unwrap_or_default();
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/octet-stream")
                .body(Full::new(body))
                .unwrap()
        }

        ("GET", "/headers") => Response::builder()
            .status(StatusCode::OK)
            .header("set-cookie", "a=1")
            .header("set-cookie", "b=2")
            .header("x-forwarded-seen", forwarded_host)
            .body(Full::new(Bytes::from_static(b"headers")))
            .unwrap(),

        ("GET", "/teapot") => Response::builder()
            .status(StatusCode::IM_A_TEAPOT)
            .body(Full::new(Bytes::from_static(b"short and stout")))
            .unwrap(),

        ("GET", p) if p.starts_with("/big/") => {
            let n: usize = p.trim_start_matches("/big/").parse().unwrap_or(0);
            Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from(vec![b'x'; n])))
                .unwrap()
        }

        _ => Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::from_static(b"local: not found")))
            .unwrap(),
    };

    Ok(response)
}

/// Starts an edge server bound to ephemeral ports, with anonymous auth.
pub async fn start_edge() -> RunningServer {
    let config = ServerConfig {
        control_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
        peer_addr: "127.0.0.1:0".parse().unwrap(),
        base_domain: "localhost".into(),
        public_scheme: "http".into(),
        allow_anonymous: true,
        heartbeat_ms: 1_000,
        response_timeout_ms: 5_000,
        ..ServerConfig::default()
    };
    start(config).await.expect("edge server should start")
}

/// A running agent plus the public URL it was granted.
pub struct RunningAgent {
    pub public_url: String,
    pub host: String,
    shutdown: watch::Sender<bool>,
}

impl RunningAgent {
    pub fn stop(&self) {
        let _ = self.shutdown.send(true);
    }
}

/// Starts an agent against `edge`, forwarding to `target`, and waits until its
/// tunnel is online.
///
/// Returns `Err` with the edge's rejection reason when registration fails, so
/// tests can assert on it.
pub async fn start_agent(
    edge: &RunningServer,
    target: SocketAddr,
    subdomain: Option<&str>,
) -> Result<RunningAgent, String> {
    start_agent_with(
        edge,
        AgentOptions {
            protocol: TunnelProtocol::Http,
            remote_port: None,
            server: String::new(),
            token: "test-token".into(),
            forward_addr: target.to_string(),
            subdomain: subdomain.map(str::to_string),
            domain: None,
            rewrite_host: false,
            max_retries: 3,
            ca_cert: None,
            tls_server_name: None,
        },
    )
    .await
}

/// Starts a raw TCP agent against `edge`, forwarding to `target`.
pub async fn start_tcp_agent(
    edge: &RunningServer,
    target: SocketAddr,
    remote_port: Option<u16>,
) -> Result<RunningAgent, String> {
    start_agent_with(
        edge,
        AgentOptions {
            protocol: TunnelProtocol::Tcp,
            remote_port,
            server: String::new(),
            token: "test-token".into(),
            forward_addr: target.to_string(),
            subdomain: None,
            domain: None,
            rewrite_host: false,
            max_retries: 3,
            ca_cert: None,
            tls_server_name: None,
        },
    )
    .await
}

/// Starts an agent with explicit options, pointed at `edge`'s control plane.
pub async fn start_agent_with(
    edge: &RunningServer,
    mut options: AgentOptions,
) -> Result<RunningAgent, String> {
    if options.server.is_empty() {
        options.server = format!("http://{}", edge.control_addr);
    }

    let (events_tx, mut events_rx) = mpsc::channel(64);
    let (shutdown, shutdown_rx) = watch::channel(false);
    tokio::spawn(norupo::run(options, events_tx, shutdown_rx));

    let wait = async {
        while let Some(event) = events_rx.recv().await {
            match event {
                AgentEvent::TunnelReady(status) => {
                    let host = status
                        .public_url
                        .split("://")
                        .nth(1)
                        .unwrap_or_default()
                        .to_string();
                    return Ok(RunningAgent {
                        public_url: status.public_url,
                        host,
                        shutdown: shutdown.clone(),
                    });
                }
                AgentEvent::TunnelRejected(reason) => return Err(reason),
                _ => {}
            }
        }
        Err("agent stopped before its tunnel came online".to_string())
    };

    tokio::time::timeout(READY_TIMEOUT, wait)
        .await
        .unwrap_or_else(|_| Err("timed out waiting for the tunnel to come online".into()))
}

impl RunningAgent {
    /// The public port of a TCP tunnel (`tcp://host:PORT`).
    pub fn tcp_port(&self) -> u16 {
        self.public_url
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse().ok())
            .expect("a tcp:// public URL with a port")
    }
}

// ---------------------------------------------------------------------------
// Raw TCP fixtures
// ---------------------------------------------------------------------------

/// Finds `n` ports that are free on `ip` right now.
///
/// There is an unavoidable window between releasing these and the edge
/// binding them, but ephemeral ports are handed out round-robin, so a
/// collision inside that window is vanishingly unlikely.
pub async fn free_ports(ip: &str, n: usize) -> Vec<u16> {
    let mut listeners = Vec::with_capacity(n);
    for _ in 0..n {
        listeners.push(
            TcpListener::bind((ip, 0))
                .await
                .expect("bind an ephemeral port"),
        );
    }
    listeners
        .iter()
        .map(|l| l.local_addr().expect("addr").port())
        .collect()
}

/// An edge config with TCP tunnels on `ports`, bound on `ip`.
pub fn tcp_edge_config(ip: &str, ports: &[u16]) -> ServerConfig {
    ServerConfig {
        control_addr: format!("{ip}:0").parse().unwrap(),
        http_addr: format!("{ip}:0").parse().unwrap(),
        peer_addr: format!("{ip}:0").parse().unwrap(),
        base_domain: "localhost".into(),
        public_scheme: "http".into(),
        allow_anonymous: true,
        heartbeat_ms: 1_000,
        response_timeout_ms: 5_000,
        tcp_ports: Some(PortSet::new(ports.iter().copied())),
        tcp_bind_ip: ip.parse().unwrap(),
        ..ServerConfig::default()
    }
}

/// Starts an edge with `n` raw TCP tunnel ports on loopback.
pub async fn start_tcp_edge(n: usize) -> RunningServer {
    // Retry on the rare race where a just-released port was taken again.
    for _ in 0..5 {
        let ports = free_ports("127.0.0.1", n).await;
        if let Ok(edge) = start(tcp_edge_config("127.0.0.1", &ports)).await {
            return edge;
        }
    }
    panic!("could not bind {n} TCP tunnel ports");
}

/// A local raw TCP service the agent forwards to.
pub struct TcpApp {
    pub addr: SocketAddr,
    /// Fires once per accepted connection when the agent's side of it closes.
    pub closed: mpsc::UnboundedReceiver<()>,
}

/// Starts a TCP echo server. It echoes until EOF, then half-closes.
pub async fn start_echo_server() -> TcpApp {
    start_tcp_app(None).await
}

/// Starts a server that speaks first: it writes `banner` on accept, then
/// echoes like [`start_echo_server`].
pub async fn start_banner_server(banner: &'static [u8]) -> TcpApp {
    start_tcp_app(Some(banner)).await
}

async fn start_tcp_app(banner: Option<&'static [u8]>) -> TcpApp {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tcp app");
    let addr = listener.local_addr().expect("tcp app addr");
    let (closed_tx, closed) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                continue;
            };
            let closed_tx = closed_tx.clone();
            tokio::spawn(async move {
                if let Some(banner) = banner {
                    if socket.write_all(banner).await.is_err() {
                        return;
                    }
                }
                let (mut rd, mut wr) = socket.split();
                let _ = tokio::io::copy(&mut rd, &mut wr).await;
                let _ = wr.shutdown().await;
                let _ = closed_tx.send(());
            });
        }
    });
    TcpApp { addr, closed }
}

/// Connects to an edge's public TCP port.
pub async fn connect_public(edge: &RunningServer, port: u16) -> TcpStream {
    let ip = edge.tcp_addrs.first().expect("edge has TCP ports").ip();
    TcpStream::connect((ip, port))
        .await
        .expect("connect to the public TCP port")
}

/// Writes `payload`, half-closes, and reads everything back until EOF.
pub async fn tcp_round_trip(mut socket: TcpStream, payload: Vec<u8>) -> Vec<u8> {
    let (mut rd, mut wr) = socket.split();
    let write = async {
        wr.write_all(&payload).await.expect("write");
        wr.shutdown().await.expect("half-close");
    };
    let read = async {
        let mut out = Vec::new();
        rd.read_to_end(&mut out).await.expect("read");
        out
    };
    let ((), out) = tokio::time::timeout(READY_TIMEOUT, async { tokio::join!(write, read) })
        .await
        .expect("TCP round trip timed out");
    out
}

/// A response collected from the public edge.
pub struct PublicResponse {
    pub status: StatusCode,
    pub headers: http::HeaderMap,
    pub body: Bytes,
}

/// Sends a request to the edge's public listener with an explicit `Host`.
///
/// This is exactly what a browser does once DNS has resolved the tunnel
/// hostname to the edge's address.
pub async fn public_request(
    edge: &RunningServer,
    host: &str,
    method: &str,
    path: &str,
    body: Bytes,
) -> PublicResponse {
    let client: hyper_util::client::legacy::Client<_, Full<Bytes>> =
        hyper_util::client::legacy::Client::builder(TokioExecutor::new())
            .build(hyper_util::client::legacy::connect::HttpConnector::new());

    let request = Request::builder()
        .method(method)
        .uri(format!("http://{}{}", edge.http_addr, path))
        // The edge routes on this header, not on the address we dialled.
        .header("host", host)
        .body(Full::new(body))
        .expect("valid request");

    let response = client.request(request).await.expect("edge should answer");
    let (parts, body) = response.into_parts();
    let body = body
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();

    PublicResponse {
        status: parts.status,
        headers: parts.headers,
        body,
    }
}

// ---------------------------------------------------------------------------
// TLS fixtures
// ---------------------------------------------------------------------------

/// A response collected over HTTPS.
pub struct HttpsResponse {
    pub status: StatusCode,
    pub headers: http::HeaderMap,
    pub body: Bytes,
}

/// Opens a verified TLS connection to `addr`, sending `sni`, trusting only
/// `root_pem`. Fails exactly when a real client would.
pub async fn tls_connect(
    addr: SocketAddr,
    sni: &str,
    root_pem: &[u8],
    alpn: &[&[u8]],
) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName};

    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(root_pem) {
        roots
            .add(cert.map_err(std::io::Error::other)?)
            .map_err(std::io::Error::other)?;
    }
    let mut config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        norupo_server::tls::crypto_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(std::io::Error::other)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();

    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
    let tcp = TcpStream::connect(addr).await?;
    let name = ServerName::try_from(sni.to_string()).map_err(std::io::Error::other)?;
    connector.connect(name, tcp).await
}

/// `GET path` over HTTPS with HTTP/2 negotiated by ALPN, as most browsers
/// and `curl` do. The host travels in `:authority`, not in a `Host` header.
pub async fn https2_get(
    addr: SocketAddr,
    host: &str,
    root_pem: &[u8],
    path: &str,
) -> std::io::Result<HttpsResponse> {
    let tls = tls_connect(addr, host, root_pem, &[b"h2"]).await?;
    assert_eq!(
        tls.get_ref().1.alpn_protocol(),
        Some(&b"h2"[..]),
        "the edge should negotiate HTTP/2"
    );
    let (mut sender, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(tls),
    )
    .await
    .map_err(std::io::Error::other)?;
    tokio::spawn(conn);
    let request = Request::builder()
        .version(http::Version::HTTP_2)
        .uri(format!("https://{host}{path}"))
        .body(Full::new(Bytes::new()))
        .expect("valid request");
    let response = sender
        .send_request(request)
        .await
        .map_err(std::io::Error::other)?;
    let (parts, body) = response.into_parts();
    let body = body
        .collect()
        .await
        .map(|c| c.to_bytes())
        .map_err(std::io::Error::other)?;
    Ok(HttpsResponse {
        status: parts.status,
        headers: parts.headers,
        body,
    })
}

/// `GET path` over HTTPS/1.1 to `addr`, as a browser would after resolving
/// `host` to the edge.
pub async fn https_get(
    addr: SocketAddr,
    host: &str,
    root_pem: &[u8],
    path: &str,
) -> std::io::Result<HttpsResponse> {
    let tls = tls_connect(addr, host, root_pem, &[b"http/1.1"]).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(std::io::Error::other)?;
    tokio::spawn(conn);
    let request = Request::builder()
        .uri(path)
        .header("host", host)
        .body(Full::new(Bytes::new()))
        .expect("valid request");
    let response = sender
        .send_request(request)
        .await
        .map_err(std::io::Error::other)?;
    let (parts, body) = response.into_parts();
    let body = body
        .collect()
        .await
        .map(|c| c.to_bytes())
        .map_err(std::io::Error::other)?;
    Ok(HttpsResponse {
        status: parts.status,
        headers: parts.headers,
        body,
    })
}
