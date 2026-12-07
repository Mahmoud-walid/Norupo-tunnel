//! Dialling the edge's control plane, over plaintext or TLS.

use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

/// How long a connection attempt to the edge may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Builds the gRPC endpoint for `server`.
///
/// `https://` URLs use TLS, verified against the public web roots plus, if
/// given, `ca_cert` — the edge's private CA in `--tls self-signed` mode, or a
/// company CA. `http://` URLs are plaintext and ignore `ca_cert`.
///
/// # Errors
/// Fails for a malformed URL or an unreadable CA file. These are user errors
/// that retrying will not fix.
pub fn endpoint(
    server: &str,
    ca_cert: Option<&Path>,
    tls_server_name: Option<&str>,
) -> anyhow::Result<Endpoint> {
    let endpoint = Endpoint::from_shared(server.to_string())
        .with_context(|| format!("`{server}` is not a valid edge URL"))?
        .connect_timeout(CONNECT_TIMEOUT)
        .tcp_nodelay(true);

    if !server.starts_with("https://") {
        return Ok(endpoint);
    }

    let mut tls = ClientTlsConfig::new().with_webpki_roots();
    if let Some(name) = tls_server_name {
        // Dial one address, verify another name: an IP, or an internal load
        // balancer, in front of an edge whose certificate names its public
        // host.
        tls = tls.domain_name(name);
    }
    if let Some(path) = ca_cert {
        let pem = std::fs::read(path)
            .with_context(|| format!("reading the CA certificate {}", path.display()))?;
        tls = tls.ca_certificate(Certificate::from_pem(pem));
    }
    endpoint
        .tls_config(tls)
        .context("configuring TLS for the edge connection")
}

/// Connects to the edge.
///
/// # Errors
/// Fails if the endpoint is invalid or the edge cannot be reached.
pub async fn connect(
    server: &str,
    ca_cert: Option<&Path>,
    tls_server_name: Option<&str>,
) -> anyhow::Result<Channel> {
    let endpoint = endpoint(server, ca_cert, tls_server_name)?;
    endpoint
        .connect()
        .await
        .with_context(|| format!("connecting to {server}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plaintext_and_tls_urls_both_build() {
        assert!(endpoint("http://127.0.0.1:7000", None, None).is_ok());
        assert!(endpoint("https://edge.example.com:7000", None, None).is_ok());
        assert!(endpoint("https://10.0.0.7:7000", None, Some("edge.example.com")).is_ok());
    }

    #[test]
    fn a_missing_ca_file_is_reported_not_ignored() {
        let err = endpoint(
            "https://edge.example.com:7000",
            Some(Path::new("/definitely/not/here.pem")),
            None,
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains("not/here.pem"), "{err:#}");
    }

    #[test]
    fn junk_urls_are_rejected() {
        assert!(endpoint("not a url", None, None).is_err());
    }
}
