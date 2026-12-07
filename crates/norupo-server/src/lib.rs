//! The Norupo edge server.
//!
//! A single process runs three listeners:
//!
//! | Listener | Audience | Purpose |
//! |----------|----------|---------|
//! | control  | agents   | gRPC `TunnelControl.Session` |
//! | http     | internet | public traffic, routed by `Host` |
//! | peer     | siblings | cross-node hand-off, `/__norupo/*` |
//! | https    | internet | public traffic over built-in TLS (`--tls`) |
//! | tcp      | internet | raw TCP tunnels, one listener per `--tcp-ports` port |
//!
//! [`start`] wires them together and hands back a [`RunningServer`] that knows
//! the addresses it actually bound — which is what makes integration tests able
//! to use port 0 and avoid flaky fixed-port collisions.

pub mod config;
pub mod control;
pub mod http;
pub mod ingress;
pub mod peer;
pub mod session;
pub mod state;
pub mod tcp_ingress;
pub mod tls;
pub mod tokens;

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use norupo_core::auth::{AuthProvider, StaticTokenAuth};
use norupo_core::ids;
use norupo_core::kv::SharedKv;
use norupo_core::registry::{MemoryRegistry, SharedRegistry};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tracing::info;

pub use config::ServerConfig;
pub use state::AppState;

/// How long [`RunningServer::shutdown`] lets open connections finish. Below
/// the 10 s that `docker stop` and most orchestrators wait before `SIGKILL`.
const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(8);

/// A started edge server.
pub struct RunningServer {
    /// Address the public HTTP listener actually bound.
    pub http_addr: SocketAddr,
    /// Address the public HTTPS listener actually bound, with `--tls`.
    pub https_addr: Option<SocketAddr>,
    /// Address the gRPC control plane actually bound.
    pub control_addr: SocketAddr,
    /// Address the internal peer listener actually bound.
    pub peer_addr: SocketAddr,
    /// Addresses of the raw TCP tunnel ports, in port order. Empty when TCP
    /// tunnels are disabled.
    pub tcp_addrs: Vec<SocketAddr>,
    /// Shared state, exposed so tests and admin surfaces can inspect it.
    pub state: state::Shared,
    shutdown: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl RunningServer {
    /// Signals every listener to stop, releases this node's routing-table
    /// claims so agents can re-register on another node at once, and waits
    /// for the listeners.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown.send(true);
        control::teardown_all(&self.state).await;
        let drain = async {
            for task in &mut self.tasks {
                // A listener that already exited is not an error.
                let _ = task.await;
            }
        };
        if tokio::time::timeout(SHUTDOWN_GRACE, drain).await.is_err() {
            tracing::warn!(
                grace = ?SHUTDOWN_GRACE,
                "connections still open after the shutdown grace period; closing them"
            );
            for task in &self.tasks {
                task.abort();
            }
        }
    }
}

/// Builds the shared key-value store (TLS state) named by the config: Redis
/// when the cluster has one, nothing otherwise.
async fn build_shared_kv(config: &ServerConfig) -> anyhow::Result<Option<SharedKv>> {
    match config.redis_url.as_deref() {
        #[cfg(feature = "redis-registry")]
        Some(url) => {
            let kv = norupo_core::kv::RedisKv::connect(url, config.redis_prefix.clone())
                .await
                .with_context(|| format!("connecting to redis at {url}"))?;
            Ok(Some(Arc::new(kv)))
        }
        _ => Ok(None),
    }
}

/// Builds the routing table backend named by the config.
async fn build_registry(config: &ServerConfig) -> anyhow::Result<SharedRegistry> {
    match config.redis_url.as_deref() {
        #[cfg(feature = "redis-registry")]
        Some(url) => {
            let registry =
                norupo_core::registry::RedisRegistry::connect(url, config.redis_prefix.clone())
                    .await
                    .with_context(|| format!("connecting to redis at {url}"))?;
            info!("routing table: redis ({url})");
            Ok(Arc::new(registry))
        }
        #[cfg(not(feature = "redis-registry"))]
        Some(_) => anyhow::bail!(
            "this build has the `redis-registry` feature disabled; rebuild with it to use --redis-url"
        ),
        None => {
            info!("routing table: in-memory (single node only)");
            Ok(Arc::new(MemoryRegistry::new()))
        }
    }
}

/// Builds the auth provider named by the config.
fn build_auth(config: &ServerConfig) -> anyhow::Result<Arc<dyn AuthProvider>> {
    if let Some(path) = &config.tokens_file {
        let principals = tokens::load(path)
            .with_context(|| format!("loading tokens from {}", path.display()))?;
        info!(tokens = principals.len(), "auth: static token file");
        return Ok(Arc::new(StaticTokenAuth::new(principals)));
    }
    if config.allow_anonymous {
        tracing::warn!(
            "auth: ANONYMOUS — every connection is accepted. Never do this on a public edge."
        );
        return Ok(Arc::new(StaticTokenAuth::allow_anonymous()));
    }
    anyhow::bail!("no authentication configured: pass --tokens-file, or --allow-anonymous for local development")
}

/// Starts every listener. Returns once all of them are bound.
///
/// # Errors
/// Fails if a listener cannot bind, Redis is unreachable, or auth is
/// misconfigured.
pub async fn start(config: ServerConfig) -> anyhow::Result<RunningServer> {
    let registry = build_registry(&config).await?;
    let shared = build_shared_kv(&config).await?;
    start_with_stores(config, registry, shared).await
}

/// Starts the server against a routing table the caller already built.
///
/// This is how you run several edge nodes in one process — which is exactly
/// what the cross-node tests do, and what an embedded deployment would do.
///
/// # Errors
/// Fails if a listener cannot bind or auth is misconfigured.
pub async fn start_with_registry(
    config: ServerConfig,
    registry: SharedRegistry,
) -> anyhow::Result<RunningServer> {
    start_with_stores(config, registry, None).await
}

/// Starts the server against a routing table and, optionally, a shared store
/// for TLS state (certificates, ACME challenges) that other nodes also use.
///
/// # Errors
/// Fails if a listener cannot bind, auth or TLS is misconfigured, or an ACME
/// account cannot be loaded or registered.
pub async fn start_with_stores(
    config: ServerConfig,
    registry: SharedRegistry,
    shared: Option<SharedKv>,
) -> anyhow::Result<RunningServer> {
    let node_id = config.node_id.clone().unwrap_or_else(ids::node_id);
    let auth = build_auth(&config)?;
    let tls = tls::TlsManager::build(&config, Arc::clone(&registry), shared, &node_id).await?;

    // Bind everything before spawning anything: a half-started server that
    // serves control but not HTTP is worse than a clean startup failure.
    let http_listener = TcpListener::bind(config.http_addr)
        .await
        .with_context(|| format!("binding public HTTP listener on {}", config.http_addr))?;
    let peer_listener = TcpListener::bind(config.peer_addr)
        .await
        .with_context(|| format!("binding peer listener on {}", config.peer_addr))?;
    let control_listener = TcpListener::bind(config.control_addr)
        .await
        .with_context(|| format!("binding gRPC control listener on {}", config.control_addr))?;

    let tcp_listeners = tcp_ingress::bind(&config).await?;
    let https_listener = match &tls {
        Some(_) => Some(
            TcpListener::bind(config.https_addr)
                .await
                .with_context(|| {
                    format!("binding public HTTPS listener on {}", config.https_addr)
                })?,
        ),
        None => None,
    };

    let http_addr = http_listener.local_addr()?;
    let https_addr = https_listener
        .as_ref()
        .map(TcpListener::local_addr)
        .transpose()?;
    let tcp_addrs = tcp_listeners
        .iter()
        .map(TcpListener::local_addr)
        .collect::<std::io::Result<Vec<_>>>()?;
    let peer_addr = peer_listener.local_addr()?;
    let control_addr = control_listener.local_addr()?;

    // When the operator did not pin an advertise address, derive it from the
    // port we actually bound, so port 0 still yields something dialable.
    let node_addr = config
        .advertise_addr
        .clone()
        .unwrap_or_else(|| peer_addr.to_string());

    let state: state::Shared = Arc::new(AppState {
        config: config.clone(),
        node_id: node_id.clone(),
        node_addr,
        registry,
        auth,
        sessions: Arc::new(session::SessionManager::new()),
        tls: tls.clone(),
    });

    let peers = Arc::new(peer::PeerClient::new(node_id.clone()));
    let (shutdown, shutdown_rx) = watch::channel(false);
    let mut tasks = Vec::with_capacity(5);

    // Raw TCP tunnel ports.
    tasks.push(tokio::spawn(tcp_ingress::serve(
        Arc::clone(&state),
        tcp_listeners,
        Arc::clone(&peers),
        shutdown_rx.clone(),
    )));

    // Public ingress.
    tasks.push(tokio::spawn({
        let state = Arc::clone(&state);
        let peers = Arc::clone(&peers);
        let rx = shutdown_rx.clone();
        async move {
            if let Err(e) =
                ingress::serve(state, http_listener, ingress::Role::Public, peers, rx, None).await
            {
                tracing::error!(error = %e, "public ingress stopped");
            }
        }
    }));

    // Public HTTPS ingress: the same routing, behind built-in TLS.
    if let (Some(listener), Some(tls)) = (https_listener, tls.clone()) {
        tasks.push(tokio::spawn({
            let state = Arc::clone(&state);
            let peers = Arc::clone(&peers);
            let rx = shutdown_rx.clone();
            async move {
                if let Err(e) =
                    ingress::serve(state, listener, ingress::Role::Public, peers, rx, Some(tls))
                        .await
                {
                    tracing::error!(error = %e, "public HTTPS ingress stopped");
                }
            }
        }));
    }

    // Internal peer ingress.
    tasks.push(tokio::spawn({
        let state = Arc::clone(&state);
        let peers = Arc::clone(&peers);
        let rx = shutdown_rx.clone();
        async move {
            if let Err(e) =
                ingress::serve(state, peer_listener, ingress::Role::Peer, peers, rx, None).await
            {
                tracing::error!(error = %e, "peer ingress stopped");
            }
        }
    }));

    // gRPC control plane, over TLS when `--tls` is on.
    tasks.push(tokio::spawn({
        let state = Arc::clone(&state);
        let rx = shutdown_rx.clone();
        let tls = tls.clone();
        async move {
            let service = control::ControlService::new(state).into_server();
            let mut stop = rx.clone();
            let shutdown_signal = async move {
                // Resolve when the shutdown flag flips to true.
                while stop.changed().await.is_ok() {
                    if *stop.borrow() {
                        return;
                    }
                }
            };
            let server = tonic::transport::Server::builder().add_service(service);
            let result = match tls {
                None => {
                    server
                        .serve_with_incoming_shutdown(
                            TcpListenerStream::new(control_listener),
                            shutdown_signal,
                        )
                        .await
                }
                Some(tls) => {
                    server
                        .serve_with_incoming_shutdown(
                            tls_incoming(control_listener, tls, rx),
                            shutdown_signal,
                        )
                        .await
                }
            };
            if let Err(e) = result {
                tracing::error!(error = %e, "control plane stopped");
            }
        }
    }));

    info!(
        %node_id,
        %http_addr,
        https_addr = ?https_addr,
        %control_addr,
        %peer_addr,
        base_domain = %config.base_domain,
        "norupo edge ready"
    );

    Ok(RunningServer {
        http_addr,
        https_addr,
        control_addr,
        peer_addr,
        tcp_addrs,
        state,
        shutdown,
        tasks,
    })
}

/// Accepts control-plane connections and completes their TLS handshakes in
/// parallel, yielding only the ones that succeed. A handshake runs on its own
/// task so that one slow or hostile client cannot stall every other agent's
/// connect.
fn tls_incoming(
    listener: TcpListener,
    tls: Arc<tls::TlsManager>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio_stream::wrappers::ReceiverStream<
    std::io::Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>,
> {
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                result = listener.accept() => result,
                _ = shutdown.changed() => return,
            };
            let Ok((stream, remote)) = accepted else {
                continue;
            };
            let tls = Arc::clone(&tls);
            let tx = tx.clone();
            tokio::spawn(async move {
                match tls.accept(stream, tls::Alpn::Grpc).await {
                    Ok(stream) => {
                        let _ = tx.send(Ok(stream)).await;
                    }
                    Err(e) => {
                        tracing::debug!(%remote, error = %e, "control-plane TLS handshake failed")
                    }
                }
            });
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}
