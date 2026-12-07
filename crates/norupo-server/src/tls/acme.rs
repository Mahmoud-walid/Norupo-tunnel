//! ACME (RFC 8555) issuance with the HTTP-01 challenge, against any ACME
//! server: Let's Encrypt, ZeroSSL, a private step-ca, or Pebble in tests.
//!
//! HTTP-01 is the challenge that needs nothing but this edge: the CA fetches
//! `http://HOST/.well-known/acme-challenge/TOKEN`, which lands on the edge's
//! own HTTP listener. Responses are kept in the shared challenge store, so the
//! validation request may land on any node of a cluster.

use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context};
use instant_acme::{
    Account, AccountCredentials, AuthorizationStatus, ChallengeType, Identifier, NewAccount,
    NewOrder, OrderStatus, RetryPolicy,
};
use norupo_core::kv::SharedKv;
use tracing::info;

/// Prefix of the challenge-response keys in the challenge store.
pub const CHALLENGE_PREFIX: &str = "acme-challenge:";

/// How long a challenge response is kept. The CA validates within seconds;
/// this only bounds how long an abandoned one lingers.
const CHALLENGE_TTL: Duration = Duration::from_secs(10 * 60);

/// How long to wait for the CA to validate and then to issue.
const ORDER_TIMEOUT: Duration = Duration::from_secs(90);

pub struct AcmeIssuer {
    account: Account,
    challenges: SharedKv,
}

impl AcmeIssuer {
    /// Loads the ACME account for `directory` from `store`, registering a new
    /// one (and saving it) if there is none.
    pub async fn connect(
        directory: &str,
        email: Option<&str>,
        ca_root: Option<&Path>,
        store: &SharedKv,
        challenges: SharedKv,
    ) -> anyhow::Result<Self> {
        let builder = || match ca_root {
            Some(root) => Account::builder_with_root(root)
                .with_context(|| format!("loading ACME CA root {}", root.display())),
            None => Account::builder().context("building the ACME HTTP client"),
        };

        // One account per directory, so switching from a staging CA to a
        // production one cannot reuse a key the other CA has never seen.
        let key = format!("acme-account:{directory}");
        let account = if let Some(raw) = store.get(&key).await? {
            let credentials: AccountCredentials =
                serde_json::from_slice(&raw).context("parsing the stored ACME account")?;
            builder()?
                .from_credentials(credentials)
                .await
                .context("restoring the ACME account")?
        } else {
            let contact = email.map(|e| format!("mailto:{e}"));
            let contacts: Vec<&str> = contact.iter().map(String::as_str).collect();
            let (account, credentials) = builder()?
                .create(
                    &NewAccount {
                        contact: &contacts,
                        terms_of_service_agreed: true,
                        only_return_existing: false,
                    },
                    directory.to_string(),
                    None,
                )
                .await
                .with_context(|| format!("registering an ACME account at {directory}"))?;
            store
                .put(&key, &serde_json::to_vec(&credentials)?, None)
                .await?;
            info!(%directory, "registered a new ACME account");
            account
        };

        Ok(Self {
            account,
            challenges,
        })
    }

    /// Obtains a certificate for `host`. Returns chain PEM followed by the key
    /// PEM — the format the TLS store keeps.
    pub async fn issue(&self, host: &str) -> anyhow::Result<String> {
        let identifiers = [Identifier::Dns(host.to_string())];
        let mut order = self
            .account
            .new_order(&NewOrder::new(&identifiers))
            .await
            .with_context(|| format!("creating an ACME order for {host}"))?;

        let mut tokens = Vec::new();
        let result = async {
            let mut authorizations = order.authorizations();
            while let Some(authorization) = authorizations.next().await {
                let mut authorization = authorization?;
                match authorization.status {
                    AuthorizationStatus::Pending => {}
                    AuthorizationStatus::Valid => continue,
                    status => bail!("authorization for {host} is {status:?}"),
                }
                let mut challenge = authorization
                    .challenge(ChallengeType::Http01)
                    .with_context(|| format!("the CA offered no HTTP-01 challenge for {host}"))?;
                let token = challenge.token.clone();
                let response = challenge.key_authorization();
                self.challenges
                    .put(
                        &format!("{CHALLENGE_PREFIX}{token}"),
                        response.as_str().as_bytes(),
                        Some(CHALLENGE_TTL),
                    )
                    .await?;
                tokens.push(token);
                challenge.set_ready().await?;
            }

            let retry = RetryPolicy::new().timeout(ORDER_TIMEOUT);
            let status = order.poll_ready(&retry).await?;
            if status != OrderStatus::Ready {
                bail!("ACME order for {host} ended {status:?}");
            }
            let key_pem = order.finalize().await?;
            let chain_pem = order.poll_certificate(&retry).await?;
            Ok(format!("{}\n{key_pem}", chain_pem.trim_end()))
        }
        .await;

        for token in tokens {
            let _ = self
                .challenges
                .delete(&format!("{CHALLENGE_PREFIX}{token}"))
                .await;
        }
        result
    }
}

/// The key authorization to serve for `token`, if an order is waiting on it.
pub async fn challenge_response(challenges: &SharedKv, token: &str) -> Option<Vec<u8>> {
    // Tokens are base64url; anything else is not ours and must not become a
    // store key.
    if token.is_empty()
        || token.len() > 256
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return None;
    }
    challenges
        .get(&format!("{CHALLENGE_PREFIX}{token}"))
        .await
        .ok()
        .flatten()
}
