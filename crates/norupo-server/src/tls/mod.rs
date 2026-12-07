//! Built-in TLS: termination for the public HTTPS listener and the control
//! plane, with certificates from files, a private CA, or any ACME server.
//!
//! # On-demand certificates
//!
//! In `self-signed` and `acme` modes there is no wildcard certificate: a
//! wildcard needs the ACME DNS-01 challenge, which needs an API on someone's
//! DNS provider, which is exactly the outside dependency this mode exists to
//! avoid. Instead each hostname gets its own certificate, the first time it is
//! needed:
//!
//! 1. The TLS handshake's SNI names the host.
//! 2. A certificate in memory, or in the TLS store, is used as is.
//! 3. Otherwise the host must be *eligible* — the base domain, a configured
//!    `--tls-names` entry, or a hostname a live tunnel has claimed in the
//!    routing table. Anything else is refused, so a scanner sending random SNI
//!    cannot make the edge burn through a CA's rate limits.
//! 4. One node, chosen by a lock in the shared store, issues it; the others
//!    wait for it to appear in the store.
//!
//! Registering an HTTP tunnel also starts issuance in the background, so the
//! certificate is usually ready before the first visitor arrives.
//!
//! Certificates are renewed in the background once two thirds of their
//! lifetime has passed, on the first handshake after that point.

pub mod acme;
pub mod local_ca;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context};
use dashmap::DashMap;
use norupo_core::kv::{DirKv, MemoryKv, SharedKv};
use norupo_core::registry::SharedRegistry;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{Acceptor, ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream;
use tokio_rustls::LazyConfigAcceptor;
use tracing::{debug, info, warn};

use crate::config::{ServerConfig, TlsMode};

/// Longest a TLS handshake may take, including on-demand issuance.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// How long a node may hold the cluster-wide issuance lock for one host.
const ISSUE_LOCK_TTL: Duration = Duration::from_secs(180);

/// How often a node waiting on another node's issuance checks the store.
const ISSUE_POLL: Duration = Duration::from_millis(500);

/// After a failed renewal, how long before a handshake may trigger another.
const RENEW_RETRY_AFTER: Duration = Duration::from_secs(3600);

/// Which application protocol a listener speaks, for ALPN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Alpn {
    /// The public listener: HTTP/2 or HTTP/1.1.
    Http,
    /// The control plane: gRPC needs HTTP/2.
    Grpc,
}

impl Alpn {
    fn protocols(self) -> Vec<Vec<u8>> {
        match self {
            Alpn::Http => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            Alpn::Grpc => vec![b"h2".to_vec()],
        }
    }
}

/// A parsed certificate bundle plus its validity window.
pub struct Cert {
    key: Arc<CertifiedKey>,
    pub not_before: i64,
    pub not_after: i64,
}

impl Cert {
    /// Past two thirds of its lifetime: time to renew.
    fn wants_renewal(&self, now: i64) -> bool {
        let lifetime = (self.not_after - self.not_before).max(0);
        now >= self.not_after - lifetime / 3
    }

    fn expired(&self, now: i64) -> bool {
        now >= self.not_after
    }
}

/// Parses chain PEM followed by a private key PEM.
pub fn parse_bundle(pem: &[u8]) -> anyhow::Result<Cert> {
    let certs = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .context("parsing certificate PEM")?;
    let leaf = certs.first().context("no certificate in PEM")?;
    let key = PrivateKeyDer::from_pem_slice(pem).context("parsing private key PEM")?;
    let signing = rustls::crypto::ring::sign::any_supported_type(&key)
        .context("unsupported private key type")?;
    let (_, x509) = x509_parser::parse_x509_certificate(leaf)
        .map_err(|e| anyhow::anyhow!("parsing the leaf certificate: {e}"))?;
    let validity = x509.validity();
    Ok(Cert {
        not_before: validity.not_before.timestamp(),
        not_after: validity.not_after.timestamp(),
        key: Arc::new(CertifiedKey::new(certs, signing)),
    })
}

/// The crypto provider for every TLS connection this process makes.
///
/// rustls 0.23.48 deprecated its `ring` provider because it has no
/// post-quantum key exchange (X25519MLKEM768); that lives in the `aws-lc-rs`
/// provider. We stay on `ring` for now because `aws-lc-rs` needs a C
/// toolchain with cmake (and NASM on Windows) in every release build -
/// static musl, cross-compiled aarch64 and Windows ARM included - which is a
/// release-pipeline change of its own. Classical X25519 is still what most
/// clients negotiate; the switch is tracked on the roadmap.
#[allow(deprecated)]
#[must_use]
pub fn crypto_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// Hands rustls the one certificate already chosen for this handshake.
#[derive(Debug)]
struct Fixed(Arc<CertifiedKey>);

impl ResolvesServerCert for Fixed {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }
}

fn server_config(key: Arc<CertifiedKey>, alpn: Alpn) -> anyhow::Result<Arc<rustls::ServerConfig>> {
    let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(crypto_provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(Fixed(key)));
    config.alpn_protocols = alpn.protocols();
    Ok(Arc::new(config))
}

enum Issuer {
    LocalCa(Box<local_ca::LocalCa>),
    Acme(acme::AcmeIssuer),
}

impl Issuer {
    async fn issue(&self, host: &str) -> anyhow::Result<String> {
        match self {
            Issuer::LocalCa(ca) => ca.sign(host),
            Issuer::Acme(acme) => acme.issue(host).await,
        }
    }
}

struct Cached {
    cert: Cert,
    /// Set while a renewal is running, or after one failed (until the retry
    /// window passes), so handshakes do not pile renewals on top of each other.
    renewing: AtomicBool,
}

enum Source {
    /// One certificate for everything (`--tls files`).
    Static(Arc<CertifiedKey>),
    /// A certificate per hostname, issued when first needed.
    OnDemand {
        issuer: Box<Issuer>,
        /// Certificates (and the CA, and the ACME account). Persistent.
        store: SharedKv,
        cache: DashMap<String, Arc<Cached>>,
        inflight: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
    },
}

/// Owns every certificate this edge serves.
pub struct TlsManager {
    source: Source,
    /// Short-lived shared state: ACME challenge responses and issuance locks.
    scratch: SharedKv,
    registry: SharedRegistry,
    base_domain: String,
    names: Vec<String>,
    node_id: String,
    ca_pem: Option<String>,
}

impl TlsManager {
    /// Builds the manager named by the config, or `None` with `--tls off`.
    ///
    /// `shared` is the cluster's shared store (Redis), when there is one. It
    /// takes precedence over `--tls-dir`, because a certificate issued by one
    /// node must be servable by all of them.
    pub async fn build(
        config: &ServerConfig,
        registry: SharedRegistry,
        shared: Option<SharedKv>,
        node_id: &str,
    ) -> anyhow::Result<Option<Arc<Self>>> {
        // Several rustls users in one process (tonic, the ACME client) must
        // agree on a crypto provider. Only `ring` is compiled in; make it the
        // process default explicitly. Failing means it was already installed.
        let _ = crypto_provider().install_default();

        let base_domain = config
            .base_domain
            .trim_end_matches('.')
            .to_ascii_lowercase();
        let names = config
            .tls_names
            .iter()
            .map(|n| n.trim().trim_end_matches('.').to_ascii_lowercase())
            .filter(|n| !n.is_empty())
            .collect();

        let (store, scratch): (SharedKv, SharedKv) = match (&shared, &config.tls_dir) {
            (Some(shared), _) => (Arc::clone(shared), Arc::clone(shared)),
            (None, Some(dir)) => (Arc::new(DirKv::open(dir)?), Arc::new(MemoryKv::new())),
            (None, None) => (Arc::new(MemoryKv::new()), Arc::new(MemoryKv::new())),
        };

        let (source, ca_pem) = match config.tls {
            TlsMode::Off => return Ok(None),
            TlsMode::Files => {
                let (Some(cert), Some(key)) = (&config.tls_cert, &config.tls_key) else {
                    bail!("--tls files needs both --tls-cert and --tls-key");
                };
                let mut pem =
                    std::fs::read(cert).with_context(|| format!("reading {}", cert.display()))?;
                pem.push(b'\n');
                pem.extend(
                    std::fs::read(key).with_context(|| format!("reading {}", key.display()))?,
                );
                let parsed = parse_bundle(&pem).context("loading --tls-cert/--tls-key")?;
                info!(cert = %cert.display(), "TLS: serving a certificate from files");
                (Source::Static(parsed.key), None)
            }
            TlsMode::SelfSigned => {
                if shared.is_none() && config.tls_dir.is_none() {
                    warn!(
                        "TLS: no --tls-dir; the private CA lives in memory and changes on \
                         every restart, so clients will have to re-trust it each time"
                    );
                }
                let ca = local_ca::LocalCa::load_or_create(&store).await?;
                let ca_pem = ca.ca_pem().to_string();
                if let Some(dir) = &config.tls_dir {
                    let path = dir.join("ca.pem");
                    std::fs::create_dir_all(dir)?;
                    std::fs::write(&path, &ca_pem)
                        .with_context(|| format!("writing {}", path.display()))?;
                    info!(ca = %path.display(), "TLS: private CA; give clients this file");
                }
                (
                    on_demand(Issuer::LocalCa(Box::new(ca)), store),
                    Some(ca_pem),
                )
            }
            TlsMode::Acme => {
                let directory = config
                    .acme_directory
                    .as_deref()
                    .context("--tls acme needs --acme-directory (there is no default CA)")?;
                if shared.is_none() && config.tls_dir.is_none() {
                    warn!(
                        "TLS: no --tls-dir; ACME certificates are lost on restart and \
                         re-issued, which can hit the CA's rate limits"
                    );
                }
                let issuer = acme::AcmeIssuer::connect(
                    directory,
                    config.acme_email.as_deref(),
                    config.acme_ca_root.as_deref(),
                    &store,
                    Arc::clone(&scratch),
                )
                .await?;
                info!(%directory, "TLS: ACME (HTTP-01)");
                (on_demand(Issuer::Acme(issuer), store), None)
            }
        };

        Ok(Some(Arc::new(Self {
            source,
            scratch,
            registry,
            base_domain,
            names,
            node_id: node_id.to_string(),
            ca_pem,
        })))
    }

    /// The private CA certificate, in `self-signed` mode.
    #[must_use]
    pub fn ca_pem(&self) -> Option<&str> {
        self.ca_pem.as_deref()
    }

    /// Whether this edge answers ACME HTTP-01 challenges.
    #[must_use]
    pub fn is_acme(&self) -> bool {
        match &self.source {
            Source::OnDemand { issuer, .. } => matches!(**issuer, Issuer::Acme(_)),
            Source::Static(_) => false,
        }
    }

    /// The response to an ACME HTTP-01 challenge, if one is pending.
    pub async fn acme_challenge(&self, token: &str) -> Option<Vec<u8>> {
        if !self.is_acme() {
            return None;
        }
        acme::challenge_response(&self.scratch, token).await
    }

    /// Completes a TLS handshake, choosing the certificate from SNI.
    ///
    /// # Errors
    /// Fails if the handshake fails or times out, or no certificate can be
    /// produced for the requested name.
    pub async fn accept(
        self: &Arc<Self>,
        stream: TcpStream,
        alpn: Alpn,
    ) -> std::io::Result<TlsStream<TcpStream>> {
        let handshake = async {
            let start = LazyConfigAcceptor::new(Acceptor::default(), stream).await?;
            let sni = start
                .client_hello()
                .server_name()
                .map(|s| s.trim_end_matches('.').to_ascii_lowercase());
            let key = self.key_for(sni.as_deref()).await.map_err(|e| {
                debug!(sni = ?sni, error = %e, "no certificate for TLS handshake");
                std::io::Error::other(e)
            })?;
            let config = server_config(key, alpn).map_err(std::io::Error::other)?;
            start.into_stream(config).await
        };
        tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake)
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "TLS handshake timed out")
            })?
    }

    /// Starts issuing a certificate for `host` in the background, so it is
    /// ready before the first visitor. Called when a tunnel registers.
    pub fn prefetch(self: &Arc<Self>, host: String) {
        if !matches!(self.source, Source::OnDemand { .. }) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(e) = this.key_for(Some(&host)).await {
                warn!(%host, error = %e, "could not obtain a certificate");
            }
        });
    }

    async fn key_for(self: &Arc<Self>, sni: Option<&str>) -> anyhow::Result<Arc<CertifiedKey>> {
        match &self.source {
            Source::Static(key) => Ok(Arc::clone(key)),
            Source::OnDemand { .. } => {
                // No SNI means the client dialled an IP address. The base
                // domain's certificate is the only sensible answer.
                let host = sni.unwrap_or(&self.base_domain);
                Ok(Arc::clone(&self.ensure(host).await?.cert.key))
            }
        }
    }

    async fn ensure(self: &Arc<Self>, host: &str) -> anyhow::Result<Arc<Cached>> {
        let Source::OnDemand {
            store,
            cache,
            inflight,
            ..
        } = &self.source
        else {
            bail!("not an on-demand TLS source");
        };
        let now = unix_now();

        if let Some(cached) = cache.get(host).map(|c| Arc::clone(&c)) {
            if !cached.cert.expired(now) {
                self.maybe_renew(host, &cached, now);
                return Ok(cached);
            }
        }

        // One issuance per host per node at a time; everyone else waits here
        // and then finds the result in the cache.
        let lock = Arc::clone(&inflight.entry(host.to_string()).or_default());
        let _guard = lock.lock().await;

        if let Some(cached) = cache.get(host).map(|c| Arc::clone(&c)) {
            if !cached.cert.expired(now) {
                return Ok(cached);
            }
        }

        if let Some(cert) = load(store, host).await.filter(|c| !c.expired(now)) {
            let cached = Arc::new(Cached {
                cert,
                renewing: AtomicBool::new(false),
            });
            cache.insert(host.to_string(), Arc::clone(&cached));
            self.maybe_renew(host, &cached, now);
            return Ok(cached);
        }

        if !self.eligible(host).await {
            bail!("`{host}` is not a tunnel or a configured name on this edge");
        }
        let cert = self.issue_shared(host, None).await?;
        let cached = Arc::new(Cached {
            cert,
            renewing: AtomicBool::new(false),
        });
        cache.insert(host.to_string(), Arc::clone(&cached));
        Ok(cached)
    }

    /// Renews in the background once a certificate is past two thirds of its
    /// life. The current certificate keeps being served meanwhile.
    fn maybe_renew(self: &Arc<Self>, host: &str, cached: &Arc<Cached>, now: i64) {
        if !cached.cert.wants_renewal(now) || cached.renewing.swap(true, Ordering::AcqRel) {
            return;
        }
        let this = Arc::clone(self);
        let host = host.to_string();
        let cached = Arc::clone(cached);
        tokio::spawn(async move {
            // A tunnel that is gone does not get its certificate renewed.
            if !this.eligible(&host).await {
                return;
            }
            match this.issue_shared(&host, Some(cached.cert.not_after)).await {
                Ok(cert) => {
                    if let Source::OnDemand { cache, .. } = &this.source {
                        cache.insert(
                            host.clone(),
                            Arc::new(Cached {
                                cert,
                                renewing: AtomicBool::new(false),
                            }),
                        );
                    }
                    info!(%host, "renewed TLS certificate");
                }
                Err(e) => {
                    warn!(%host, error = %e, "certificate renewal failed; will retry");
                    tokio::time::sleep(RENEW_RETRY_AFTER).await;
                    cached.renewing.store(false, Ordering::Release);
                }
            }
        });
    }

    /// Issues a certificate, coordinating with other nodes through the shared
    /// store so that only one of them talks to the CA.
    ///
    /// `older_than` is the `not_after` of the certificate being renewed: a
    /// stored certificate only counts as the result if it is newer.
    async fn issue_shared(&self, host: &str, older_than: Option<i64>) -> anyhow::Result<Cert> {
        let Source::OnDemand { issuer, store, .. } = &self.source else {
            bail!("not an on-demand TLS source");
        };
        let lock_key = format!("lock:cert:{host}");
        let is_fresh = |cert: &Cert| {
            !cert.expired(unix_now()) && older_than.is_none_or(|old| cert.not_after > old)
        };

        let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
        loop {
            if self
                .scratch
                .put_if_absent(&lock_key, self.node_id.as_bytes(), Some(ISSUE_LOCK_TTL))
                .await?
            {
                info!(%host, "issuing TLS certificate");
                let result = issuer.issue(host).await;
                let outcome = match result {
                    Ok(bundle) => {
                        let cert = parse_bundle(bundle.as_bytes())
                            .context("the issuer returned an unusable certificate")?;
                        store.put(&cert_key(host), bundle.as_bytes(), None).await?;
                        Ok(cert)
                    }
                    Err(e) => Err(e),
                };
                let _ = self.scratch.delete(&lock_key).await;
                return outcome;
            }

            // Another node is issuing: wait for its result to show up.
            if let Some(cert) = load(store, host).await.filter(is_fresh) {
                return Ok(cert);
            }
            if tokio::time::Instant::now() >= deadline {
                bail!("timed out waiting for another edge node to issue `{host}`");
            }
            tokio::time::sleep(ISSUE_POLL).await;
        }
    }

    /// May the edge hold a certificate for `host`?
    async fn eligible(&self, host: &str) -> bool {
        if host == self.base_domain || self.names.iter().any(|n| n == host) {
            return true;
        }
        matches!(self.registry.lookup(host).await, Ok(Some(_)))
    }
}

fn on_demand(issuer: Issuer, store: SharedKv) -> Source {
    let issuer = Box::new(issuer);
    Source::OnDemand {
        issuer,
        store,
        cache: DashMap::new(),
        inflight: DashMap::new(),
    }
}

fn cert_key(host: &str) -> String {
    format!("cert:{host}")
}

async fn load(store: &SharedKv, host: &str) -> Option<Cert> {
    let bytes = store.get(&cert_key(host)).await.ok()??;
    match parse_bundle(&bytes) {
        Ok(cert) => Some(cert),
        Err(e) => {
            warn!(%host, error = %e, "ignoring an unreadable stored certificate");
            None
        }
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cert(not_before: i64, not_after: i64) -> Cert {
        // Only the window matters for these tests.
        let store: SharedKv = Arc::new(MemoryKv::new());
        let ca = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(local_ca::LocalCa::load_or_create(&store))
            .unwrap();
        let mut parsed = parse_bundle(ca.sign("a.example.com").unwrap().as_bytes()).unwrap();
        parsed.not_before = not_before;
        parsed.not_after = not_after;
        parsed
    }

    #[test]
    fn renewal_starts_at_two_thirds_of_the_lifetime() {
        let c = cert(0, 90);
        assert!(!c.wants_renewal(59));
        assert!(c.wants_renewal(60));
        assert!(!c.expired(89));
        assert!(c.expired(90));
    }

    #[test]
    fn bundles_without_a_key_are_rejected() {
        let store: SharedKv = Arc::new(MemoryKv::new());
        let ca = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(local_ca::LocalCa::load_or_create(&store))
            .unwrap();
        assert!(parse_bundle(ca.ca_pem().as_bytes()).is_err());
        assert!(parse_bundle(b"garbage").is_err());
    }
}
