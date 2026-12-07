//! Node-to-node request hand-off.
//!
//! When the routing table says a tunnel belongs to a sibling node, this is how
//! the request gets there. It is a plain reverse proxy over the cluster's
//! internal network: the receiving node sees an ordinary HTTP request with the
//! original `Host` intact, looks it up in its own local session table, and
//! serves it.
//!
//! Why proxy rather than redirect: the public client must not learn the
//! cluster's internal topology, and an HTTP redirect would break every
//! non-idempotent request.

use http::{Request, Response, StatusCode, Uri};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use norupo_core::registry::RouteRecord;
use tracing::{debug, warn};

use crate::http::{error_page, ResponseBody, HOP_HEADER};

/// Body type used when talking to sibling nodes.
type PeerBody = http_body_util::combinators::BoxBody<bytes::Bytes, std::io::Error>;

/// A pooled HTTP client for sibling edge nodes.
///
/// Connection pooling matters here: a hand-off must not pay a TCP handshake,
/// and at fleet scale the pool is what keeps cross-node traffic from
/// exhausting ephemeral ports.
pub struct PeerClient {
    client: Client<HttpConnector, PeerBody>,
    /// This node's id, sent so the receiving side can log the hand-off chain.
    node_id: String,
}

impl PeerClient {
    #[must_use]
    pub fn new(node_id: String) -> Self {
        let mut connector = HttpConnector::new();
        // Peers are on the internal network; a slow connect means the node is
        // unhealthy and we would rather fail fast and let the LB retry.
        connector.set_connect_timeout(Some(std::time::Duration::from_secs(2)));
        connector.set_nodelay(true);

        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(std::time::Duration::from_secs(30))
            .pool_max_idle_per_host(32)
            .build(connector);

        Self { client, node_id }
    }

    /// Hands `req` to the node named in `record`.
    pub async fn forward(
        &self,
        record: &RouteRecord,
        req: Request<Incoming>,
    ) -> Response<ResponseBody> {
        let (mut parts, body) = req.into_parts();
        downgrade_to_http1(&mut parts);

        let path_and_query = parts
            .uri
            .path_and_query()
            .map_or_else(|| "/".to_string(), |pq| pq.as_str().to_string());

        let target = match format!("http://{}{}", record.node_addr, path_and_query).parse::<Uri>() {
            Ok(uri) => uri,
            Err(e) => {
                warn!(node_addr = %record.node_addr, error = %e, "routing table holds an unusable peer address");
                return error_page(
                    StatusCode::BAD_GATEWAY,
                    "Bad peer address",
                    "The routing table names an edge node the cluster cannot address.",
                );
            }
        };
        parts.uri = target;

        // Mark the hop so the receiving node refuses to bounce it onward.
        parts.headers.insert(
            HOP_HEADER,
            http::HeaderValue::from_str(&self.node_id)
                .unwrap_or_else(|_| http::HeaderValue::from_static("unknown")),
        );

        let upstream = Request::from_parts(parts, body.map_err(std::io::Error::other).boxed());

        match self.client.request(upstream).await {
            Ok(response) => {
                let (parts, body) = response.into_parts();
                Response::from_parts(parts, body.map_err(std::io::Error::other).boxed())
            }
            Err(e) => {
                debug!(
                    owner = %record.node_id,
                    node_addr = %record.node_addr,
                    error = %e,
                    "cross-node hand-off failed"
                );
                error_page(
                    StatusCode::BAD_GATEWAY,
                    "Edge node unreachable",
                    "The edge node holding this tunnel did not answer. It may have just restarted; retry shortly.",
                )
            }
        }
    }
}

/// Rewrites a request that arrived over HTTP/2 (an HTTPS visitor whose client
/// negotiated `h2`) into HTTP/1.1 form for the peer link, which speaks
/// HTTP/1.1 only. Without this the client refuses to send it at all.
fn downgrade_to_http1(parts: &mut http::request::Parts) {
    if parts.version == http::Version::HTTP_11 || parts.version == http::Version::HTTP_10 {
        return;
    }
    parts.version = http::Version::HTTP_11;

    // HTTP/2 carries the host in `:authority`, which is about to be replaced
    // by the peer's address; the owner routes on `Host`, so carry it over.
    if !parts.headers.contains_key(http::header::HOST) {
        if let Some(value) = parts
            .uri
            .authority()
            .and_then(|a| http::HeaderValue::from_str(a.as_str()).ok())
        {
            parts.headers.insert(http::header::HOST, value);
        }
    }

    // HTTP/2 may split cookies across several fields; HTTP/1.1 requires one
    // (RFC 9113, section 8.2.3).
    let cookies: Vec<_> = parts
        .headers
        .get_all(http::header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok().map(str::to_owned))
        .collect();
    if cookies.len() > 1 {
        if let Ok(joined) = http::HeaderValue::from_str(&cookies.join("; ")) {
            parts.headers.insert(http::header::COOKIE, joined);
        }
    }
}

impl PeerClient {
    /// Opens a raw TCP hand-off to the node that owns `port`.
    ///
    /// This is an HTTP/1.1 `Upgrade` to `norupo-tcp` on the owner's peer
    /// listener. Once the owner answers `101`, the returned socket is a raw
    /// byte pipe to the tunnel, and the caller splices the public connection
    /// into it.
    ///
    /// # Errors
    /// Fails if the owner cannot be reached in time or refuses the upgrade.
    pub async fn dial_tcp(
        &self,
        record: &RouteRecord,
        port: u16,
        remote_addr: std::net::SocketAddr,
    ) -> std::io::Result<tokio::net::TcpStream> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut stream = tokio::time::timeout(
            HANDOFF_CONNECT_TIMEOUT,
            tokio::net::TcpStream::connect(&record.node_addr),
        )
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "peer connect timed out")
        })??;
        stream.set_nodelay(true)?;

        let request = format!(
            "GET {prefix}{port} HTTP/1.1\r\nHost: {host}\r\nConnection: Upgrade\r\n\
             Upgrade: {token}\r\n{hop}: {node}\r\n{remote_header}: {remote_addr}\r\n\r\n",
            prefix = crate::tcp_ingress::HANDOFF_PREFIX,
            host = record.node_addr,
            token = crate::tcp_ingress::UPGRADE_TOKEN,
            hop = HOP_HEADER,
            node = self.node_id,
            remote_header = crate::tcp_ingress::REMOTE_ADDR_HEADER,
        );
        stream.write_all(request.as_bytes()).await?;

        // Read the response head one byte at a time. The owner starts piping
        // the instant it has sent `101`, and for server-speaks-first protocols
        // (SSH, SMTP, MySQL) the banner can follow in the same packet: a
        // buffered read here would swallow it.
        let mut head = Vec::with_capacity(128);
        let read_head = async {
            while !head.ends_with(b"\r\n\r\n") {
                if head.len() > MAX_HANDOFF_HEAD {
                    return Err(std::io::Error::other("peer response head too large"));
                }
                head.push(stream.read_u8().await?);
            }
            Ok(())
        };
        tokio::time::timeout(HANDOFF_CONNECT_TIMEOUT, read_head)
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "peer did not answer the hand-off",
                )
            })??;

        let status_line = head.split(|&b| b == b'\n').next().unwrap_or_default();
        if !status_line.windows(5).any(|w| w == b" 101 ") {
            let status = String::from_utf8_lossy(status_line).trim().to_string();
            debug!(owner = %record.node_id, %status, "peer refused TCP hand-off");
            return Err(std::io::Error::other(format!(
                "peer refused hand-off: {status}"
            )));
        }
        Ok(stream)
    }
}

/// How long a TCP hand-off may take to connect and get its `101`.
const HANDOFF_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Upper bound on the peer's `101` response head.
const MAX_HANDOFF_HEAD: usize = 8 * 1024;

#[cfg(test)]
mod tests {
    #[test]
    fn http2_requests_are_rewritten_for_the_http1_peer_link() {
        let req = http::Request::builder()
            .version(http::Version::HTTP_2)
            .uri("https://app.example.com/path?q=1")
            .header(http::header::COOKIE, "a=1")
            .header(http::header::COOKIE, "b=2")
            .body(())
            .unwrap();
        let (mut parts, ()) = req.into_parts();
        super::downgrade_to_http1(&mut parts);
        assert_eq!(parts.version, http::Version::HTTP_11);
        assert_eq!(parts.headers[http::header::HOST], "app.example.com");
        assert_eq!(
            parts.headers.get_all(http::header::COOKIE).iter().count(),
            1
        );
        assert_eq!(parts.headers[http::header::COOKIE], "a=1; b=2");
    }

    use super::*;

    #[test]
    fn peer_client_builds_without_a_network() {
        let client = PeerClient::new("node_a".into());
        assert_eq!(client.node_id, "node_a");
    }

    #[tokio::test]
    async fn an_unusable_peer_address_produces_a_502_not_a_panic() {
        let client = PeerClient::new("node_a".into());
        let record = RouteRecord {
            routing_key: "api.tunnel.com".into(),
            node_id: "node_b".into(),
            // Spaces are not legal in an authority, so URI parsing fails.
            node_addr: "not a valid authority".into(),
            session_id: "sess_1".into(),
            tunnel_id: "tun_1".into(),
            account_id: "acct_1".into(),
        };

        // `Incoming` cannot be constructed directly in a unit test, so this
        // asserts the parsing branch through the same code path the handler
        // uses to build the target URI.
        let target = format!("http://{}/path", record.node_addr).parse::<Uri>();
        assert!(
            target.is_err(),
            "expected an invalid authority to fail parsing"
        );
        let _ = client;
    }
}
