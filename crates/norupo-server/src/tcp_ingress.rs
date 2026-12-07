//! Raw TCP ingress: one listener per configured public port, each connection
//! piped over a multiplexed stream on the agent session that owns the port.
//!
//! The routing model is the HTTP one with the `Host` header replaced by the
//! port the connection arrived on:
//!
//! 1. A connection arrives on public port `P`.
//! 2. Look up `tcp:P` in the routing table.
//! 3. If this node owns the session, open a TCP stream on it and pipe bytes.
//! 4. Otherwise hand the connection to the owning node's peer listener with an
//!    HTTP/1.1 `Upgrade` to `norupo-tcp`, then splice the two sockets.
//!
//! Every node listens on every configured port, which is what lets a plain L4
//! load balancer forward a port range to the whole fleet: whichever node gets
//! the connection can always reach the owner.

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::BytesMut;
use http::{Request, Response, StatusCode};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use norupo_core::registry::RouteRecord;
use norupo_core::routing::RoutingKey;
use norupo_proto::ResetCode;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::http::{error_page, ResponseBody, HOP_HEADER};
use crate::peer::PeerClient;
use crate::session::{Chunk, Session, MAX_CHUNK};
use crate::state::Shared;

/// Path prefix of the peer-listener endpoint that accepts TCP hand-offs.
pub const HANDOFF_PREFIX: &str = "/__norupo/tcp/";

/// `Upgrade` token for a TCP hand-off between nodes.
pub const UPGRADE_TOKEN: &str = "norupo-tcp";

/// Carries the public client's address across a hand-off, so the agent sees
/// the real peer rather than the sibling node.
pub const REMOTE_ADDR_HEADER: &str = "x-norupo-remote-addr";

/// Binds every configured TCP tunnel port.
///
/// # Errors
/// Fails on the first port that cannot be bound. A node that silently skipped
/// a port would blackhole every connection the load balancer sent it there.
pub async fn bind(config: &crate::ServerConfig) -> anyhow::Result<Vec<TcpListener>> {
    let Some(ports) = config.tcp_ports.as_ref() else {
        return Ok(Vec::new());
    };
    let mut listeners = Vec::with_capacity(ports.len());
    for &port in ports.ports() {
        let addr = SocketAddr::new(config.tcp_bind_ip, port);
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| anyhow::anyhow!("binding TCP tunnel port {addr}: {e}"))?;
        listeners.push(listener);
    }
    Ok(listeners)
}

/// Accepts connections on every TCP tunnel port until `shutdown` flips.
pub async fn serve(
    state: Shared,
    listeners: Vec<TcpListener>,
    peers: Arc<PeerClient>,
    shutdown: watch::Receiver<bool>,
) {
    if listeners.is_empty() {
        return;
    }
    info!(ports = listeners.len(), "TCP tunnel ports listening");

    let mut tasks = Vec::with_capacity(listeners.len());
    for listener in listeners {
        let state = Arc::clone(&state);
        let peers = Arc::clone(&peers);
        let mut shutdown = shutdown.clone();
        tasks.push(tokio::spawn(async move {
            let port = listener.local_addr().map(|a| a.port()).unwrap_or_default();
            loop {
                let accepted = tokio::select! {
                    result = listener.accept() => result,
                    _ = shutdown.changed() => return,
                };
                let (socket, remote) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        warn!(port, error = %e, "TCP accept failed");
                        continue;
                    }
                };
                let _ = socket.set_nodelay(true);
                let state = Arc::clone(&state);
                let peers = Arc::clone(&peers);
                tokio::spawn(async move {
                    handle_connection(state, peers, port, socket, remote).await;
                });
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
}

/// Routes one public TCP connection.
async fn handle_connection(
    state: Shared,
    peers: Arc<PeerClient>,
    port: u16,
    socket: TcpStream,
    remote: SocketAddr,
) {
    let routing_key = RoutingKey::TcpPort(port).as_storage_key();
    let record = match state.registry.lookup(&routing_key).await {
        Ok(Some(record)) => record,
        Ok(None) => {
            debug!(port, %remote, "no tunnel on this port; closing");
            return;
        }
        Err(e) => {
            warn!(port, error = %e, "routing table lookup failed; closing TCP connection");
            return;
        }
    };

    if record.node_id == state.node_id {
        match local_session(&state, &record).await {
            Some(session) => pipe(session, &record.tunnel_id, socket, remote.to_string()).await,
            None => debug!(port, "tunnel's session is gone; closing"),
        }
        return;
    }

    // The session lives on a sibling: splice through its peer listener.
    match peers.dial_tcp(&record, port, remote).await {
        Ok(mut upstream) => {
            let mut socket = socket;
            if let Err(e) = tokio::io::copy_bidirectional(&mut socket, &mut upstream).await {
                debug!(port, error = %e, "cross-node TCP splice ended with an error");
            }
        }
        Err(e) => warn!(
            port,
            owner = %record.node_id,
            error = %e,
            "cross-node TCP hand-off failed"
        ),
    }
}

/// Finds the session a local route points at, cleaning up a stale claim.
async fn local_session(state: &Shared, record: &RouteRecord) -> Option<Arc<Session>> {
    let session = state.sessions.get(&record.session_id);
    if session.is_none() {
        // Same reasoning as the HTTP path: the claim is ours and dead.
        let _ = state
            .registry
            .release(&record.routing_key, &record.session_id)
            .await;
    }
    session
}

/// Pipes a public connection over a new TCP stream on `session`.
///
/// Half-close is preserved in both directions: EOF from the public client
/// becomes `StreamEnd` to the agent, and `StreamEnd` from the agent shuts down
/// the write side of the public connection while the client may keep sending.
/// Flow control is the same window scheme the HTTP path uses, so a slow
/// consumer on either side slows the producer instead of filling edge memory.
pub async fn pipe<IO>(session: Arc<Session>, tunnel_id: &str, io: IO, remote_addr: String)
where
    IO: AsyncRead + AsyncWrite + Send + 'static,
{
    let opened = match session.open_tcp_stream(tunnel_id, remote_addr).await {
        Ok(opened) => opened,
        Err(e) => {
            debug!(error = %e, "could not open TCP stream; closing public connection");
            return;
        }
    };
    let stream_id = opened.stream_id;
    let (mut reader, mut writer) = tokio::io::split(io);

    // Public client -> agent.
    let up_session = Arc::clone(&session);
    let mut upstream = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(MAX_CHUNK);
        loop {
            buf.reserve(MAX_CHUNK);
            match reader.read_buf(&mut buf).await {
                Ok(0) => {
                    up_session.send_stream_end(stream_id).await;
                    return;
                }
                Ok(_) => {
                    let chunk = buf.split().freeze();
                    if !up_session.send_stream_data(stream_id, chunk).await {
                        return;
                    }
                }
                Err(e) => {
                    debug!(stream_id, error = %e, "public TCP read failed");
                    up_session
                        .reset_stream(stream_id, ResetCode::PeerClosed, "public connection failed")
                        .await;
                    return;
                }
            }
        }
    });

    // Agent -> public client.
    let mut body = opened.body;
    let agent_finished_cleanly = loop {
        match body.recv().await {
            Some(Chunk::Data(bytes)) => {
                let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
                if writer.write_all(&bytes).await.is_err() {
                    break false;
                }
                // Credit goes back only once the bytes left the edge.
                session.grant_window(stream_id, len).await;
            }
            Some(Chunk::End(_)) => {
                let _ = writer.shutdown().await;
                break true;
            }
            Some(Chunk::Reset(code, message)) => {
                debug!(stream_id, ?code, %message, "agent reset TCP stream");
                break false;
            }
            // The stream was torn down: session gone, or the upstream half
            // already reset it.
            None => break false,
        }
    };

    if agent_finished_cleanly {
        // The agent half-closed; the public client may still be sending.
        let _ = (&mut upstream).await;
    } else {
        upstream.abort();
        session
            .reset_stream(stream_id, ResetCode::PeerClosed, "public connection closed")
            .await;
    }
    session.close_stream(stream_id);
}

/// Serves a TCP hand-off arriving on the peer listener.
///
/// Answers `101 Switching Protocols` and then pipes the upgraded connection
/// exactly as if it had arrived on a local public port.
pub async fn accept_handoff(state: &Shared, req: Request<Incoming>) -> Response<ResponseBody> {
    let port = req
        .uri()
        .path()
        .strip_prefix(HANDOFF_PREFIX)
        .and_then(|p| p.trim_end_matches('/').parse::<u16>().ok());
    let Some(port) = port else {
        return error_page(
            StatusCode::BAD_REQUEST,
            "Bad hand-off",
            "Malformed TCP hand-off path.",
        );
    };
    let upgrade_ok = req
        .headers()
        .get(http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case(UPGRADE_TOKEN));
    if !upgrade_ok {
        return error_page(
            StatusCode::BAD_REQUEST,
            "Bad hand-off",
            "A TCP hand-off must upgrade to norupo-tcp.",
        );
    }

    let routing_key = RoutingKey::TcpPort(port).as_storage_key();
    let record = match state.registry.lookup(&routing_key).await {
        Ok(Some(record)) => record,
        Ok(None) => {
            return error_page(
                StatusCode::NOT_FOUND,
                "Tunnel not found",
                "No tunnel on that port.",
            )
        }
        Err(_) => {
            return error_page(
                StatusCode::BAD_GATEWAY,
                "Routing unavailable",
                "The edge could not reach its routing table.",
            )
        }
    };
    if record.node_id != state.node_id {
        // One hop only, as for HTTP.
        return error_page(
            StatusCode::LOOP_DETECTED,
            "Routing loop",
            "The edge cluster disagreed about which node owns this port.",
        );
    }
    let Some(session) = local_session(state, &record).await else {
        return error_page(
            StatusCode::NOT_FOUND,
            "Tunnel not found",
            "The agent disconnected.",
        );
    };

    let remote_addr = req
        .headers()
        .get(REMOTE_ADDR_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let from = req
        .headers()
        .get(HOP_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();

    let tunnel_id = record.tunnel_id.clone();
    tokio::spawn(async move {
        match hyper::upgrade::on(req).await {
            Ok(upgraded) => pipe(session, &tunnel_id, TokioIo::new(upgraded), remote_addr).await,
            Err(e) => debug!(%from, error = %e, "TCP hand-off upgrade failed"),
        }
    });

    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(http::header::CONNECTION, "upgrade")
        .header(http::header::UPGRADE, UPGRADE_TOKEN)
        .body(crate::http::full_body(""))
        .expect("static response")
}
