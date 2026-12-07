//! A private certificate authority, for `--tls self-signed`.
//!
//! The edge generates one CA on first start (persisted in the TLS store, so
//! every node of a cluster and every restart reuses it) and signs a short-lived
//! certificate per hostname on demand. Clients trust the CA once — `ca.pem` —
//! instead of accepting an unverifiable self-signed leaf per tunnel.

use anyhow::Context;
use norupo_core::kv::SharedKv;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use time::{Duration, OffsetDateTime};

/// Store key of the CA bundle (certificate PEM followed by key PEM).
const CA_KEY: &str = "local-ca";

/// Leaf validity. Short on purpose: renewal is automatic and instant, and a
/// leaked leaf key stops mattering soon.
const LEAF_DAYS: i64 = 30;

/// CA validity. Long, because every client that trusts it would otherwise
/// need re-provisioning.
const CA_YEARS: i64 = 10;

pub struct LocalCa {
    issuer: Issuer<'static, KeyPair>,
    ca_pem: String,
}

impl LocalCa {
    /// Loads the CA from `store`, generating and saving one if there is none.
    ///
    /// Generation is a `put_if_absent`, so when several nodes start at once
    /// against one Redis exactly one CA wins and everyone loads that one.
    pub async fn load_or_create(store: &SharedKv) -> anyhow::Result<Self> {
        if let Some(bundle) = store.get(CA_KEY).await? {
            return Self::from_bundle(&bundle);
        }
        let generated = generate_ca()?;
        if store
            .put_if_absent(CA_KEY, generated.as_bytes(), None)
            .await?
        {
            tracing::info!("generated a new private TLS certificate authority");
            return Self::from_bundle(generated.as_bytes());
        }
        let bundle = store
            .get(CA_KEY)
            .await?
            .context("the CA another node stored has disappeared")?;
        Self::from_bundle(&bundle)
    }

    fn from_bundle(bundle: &[u8]) -> anyhow::Result<Self> {
        let text = std::str::from_utf8(bundle).context("CA bundle is not UTF-8 PEM")?;
        let split = text
            .find("-----BEGIN PRIVATE KEY-----")
            .context("CA bundle has no private key")?;
        let (cert_pem, key_pem) = text.split_at(split);
        let key = KeyPair::from_pem(key_pem).context("parsing the CA key")?;
        let issuer = Issuer::from_ca_cert_pem(cert_pem, key).context("parsing the CA cert")?;
        Ok(Self {
            issuer,
            ca_pem: cert_pem.trim_end().to_string() + "\n",
        })
    }

    /// The CA certificate, to hand to clients.
    #[must_use]
    pub fn ca_pem(&self) -> &str {
        &self.ca_pem
    }

    /// Signs a certificate for `host`. Returns chain PEM (leaf, then CA)
    /// followed by the leaf's key PEM — the format the TLS store keeps.
    pub fn sign(&self, host: &str) -> anyhow::Result<String> {
        // rcgen will happily encode any IA5 string as a DNS name. Callers only
        // pass eligible hosts, but a CA should not depend on that.
        rustls::pki_types::DnsName::try_from(host)
            .map_err(|_| anyhow::anyhow!("`{host}` is not a valid DNS name"))?;
        let key = KeyPair::generate().context("generating a leaf key")?;
        let mut params = CertificateParams::new(vec![host.to_string()])
            .with_context(|| format!("`{host}` is not a valid certificate name"))?;
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, host);
        params.distinguished_name = dn;
        let now = OffsetDateTime::now_utc();
        // Backdated an hour so a client with a slightly slow clock does not
        // reject a certificate issued a second ago.
        params.not_before = now - Duration::hours(1);
        params.not_after = now + Duration::days(LEAF_DAYS);
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];

        let cert = params
            .signed_by(&key, &self.issuer)
            .context("signing the leaf")?;
        Ok(format!(
            "{}{}{}",
            cert.pem(),
            self.ca_pem,
            key.serialize_pem()
        ))
    }
}

fn generate_ca() -> anyhow::Result<String> {
    let key = KeyPair::generate().context("generating the CA key")?;
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "Norupo Local CA");
    dn.push(DnType::OrganizationName, "Norupo self-hosted edge");
    params.distinguished_name = dn;
    // Path length 0: this CA signs leaves only, never another CA.
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let now = OffsetDateTime::now_utc();
    params.not_before = now - Duration::hours(1);
    params.not_after = now + Duration::days(365 * CA_YEARS);
    let cert = params.self_signed(&key).context("self-signing the CA")?;
    Ok(format!("{}{}", cert.pem(), key.serialize_pem()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use norupo_core::kv::MemoryKv;

    use super::*;

    #[tokio::test]
    async fn the_ca_is_created_once_and_reused() {
        let store: SharedKv = Arc::new(MemoryKv::new());
        let first = LocalCa::load_or_create(&store).await.unwrap();
        let second = LocalCa::load_or_create(&store).await.unwrap();
        assert_eq!(first.ca_pem(), second.ca_pem());
        assert!(first.ca_pem().starts_with("-----BEGIN CERTIFICATE-----"));
    }

    #[tokio::test]
    async fn leaves_carry_the_chain_and_the_key() {
        let store: SharedKv = Arc::new(MemoryKv::new());
        let ca = LocalCa::load_or_create(&store).await.unwrap();
        let bundle = ca.sign("api.tunnel.example.com").unwrap();
        assert_eq!(bundle.matches("BEGIN CERTIFICATE").count(), 2);
        assert_eq!(bundle.matches("BEGIN PRIVATE KEY").count(), 1);
        let parsed = super::super::parse_bundle(bundle.as_bytes()).unwrap();
        assert!(parsed.not_after > parsed.not_before);
    }

    #[test]
    fn invalid_names_are_refused() {
        let store: SharedKv = Arc::new(MemoryKv::new());
        let ca = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(LocalCa::load_or_create(&store))
            .unwrap();
        assert!(ca.sign("not a hostname").is_err());
    }
}
