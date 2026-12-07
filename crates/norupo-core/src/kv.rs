//! A minimal shared key-value store, for state that every edge node must see.
//!
//! The routing table answers "who owns this tunnel". TLS needs two more pieces
//! of cluster-wide state with the same shape:
//!
//! * **ACME challenge responses.** The CA's validation request can land on any
//!   node behind the load balancer, not just the node that placed the order.
//! * **Issued certificates.** A TLS handshake for a tunnel can land on any
//!   node too, and each node issuing its own copy would burn through the CA's
//!   rate limits.
//!
//! Three backends:
//!
//! | Backend | Use |
//! |---------|-----|
//! | [`MemoryKv`] | single node, nothing persisted |
//! | [`DirKv`] | single node, persisted to a directory (survives restarts) |
//! | `RedisKv` | a cluster, on the same Redis as the routing table |

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::{Error, Result};

/// A shared key-value store. Keys are short ASCII strings; values are bytes.
#[async_trait]
pub trait KvStore: Send + Sync + 'static {
    /// Reads a value. Expired values read as absent.
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;

    /// Writes a value, replacing any existing one. `ttl` of `None` keeps it
    /// until it is deleted or overwritten.
    async fn put(&self, key: &str, value: &[u8], ttl: Option<Duration>) -> Result<()>;

    /// Writes only if nothing (unexpired) is stored at `key`. Returns whether
    /// the write happened. This is the primitive for a cluster-wide lock.
    async fn put_if_absent(&self, key: &str, value: &[u8], ttl: Option<Duration>) -> Result<bool>;

    /// Removes a value. Removing an absent key is not an error.
    async fn delete(&self, key: &str) -> Result<()>;
}

/// Shared handle to a store.
pub type SharedKv = Arc<dyn KvStore>;

fn store_error(op: &str, e: impl std::fmt::Display) -> Error {
    Error::Internal(anyhow::anyhow!("key-value store {op} failed: {e}"))
}

// ---------------------------------------------------------------------------
// In-memory
// ---------------------------------------------------------------------------

/// A stored value and when it expires, if ever.
type Entry = (Vec<u8>, Option<Instant>);

/// Process-local store. Fine for one node; invisible to any other.
#[derive(Debug, Default)]
pub struct MemoryKv {
    entries: Mutex<HashMap<String, Entry>>,
}

impl MemoryKv {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Entry>> {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        entries.retain(|_, (_, expires)| expires.is_none_or(|at| at > now));
        entries
    }
}

#[async_trait]
impl KvStore for MemoryKv {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.lock().get(key).map(|(value, _)| value.clone()))
    }

    async fn put(&self, key: &str, value: &[u8], ttl: Option<Duration>) -> Result<()> {
        let expires = ttl.map(|ttl| Instant::now() + ttl);
        self.lock()
            .insert(key.to_string(), (value.to_vec(), expires));
        Ok(())
    }

    async fn put_if_absent(&self, key: &str, value: &[u8], ttl: Option<Duration>) -> Result<bool> {
        let mut entries = self.lock();
        if entries.contains_key(key) {
            return Ok(false);
        }
        let expires = ttl.map(|ttl| Instant::now() + ttl);
        entries.insert(key.to_string(), (value.to_vec(), expires));
        Ok(true)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.lock().remove(key);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Directory
// ---------------------------------------------------------------------------

/// One file per key under a directory, written atomically.
///
/// TTLs are not enforced on disk: this backend holds certificates and ACME
/// account keys, which carry their own expiry. Short-lived state (challenge
/// responses, locks) belongs in [`MemoryKv`] on a single node.
///
/// On Unix, files are created `0600`: they include private keys.
#[derive(Debug, Clone)]
pub struct DirKv {
    root: PathBuf,
}

impl DirKv {
    /// Opens (creating if needed) a store rooted at `root`.
    ///
    /// # Errors
    /// Fails if the directory cannot be created.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        std::fs::create_dir_all(&root)
            .map_err(|e| store_error(&format!("create {}", root.display()), e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700));
        }
        Ok(Self { root })
    }

    /// Maps a key to a file name. Keys are ours (`cert:api.example.com`), but
    /// a hostname comes from a TLS handshake, so anything that is not a plain
    /// DNS character is escaped rather than trusted near a filesystem path.
    fn path(&self, key: &str) -> PathBuf {
        let mut name = String::with_capacity(key.len());
        for b in key.bytes() {
            match b {
                b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' => {
                    name.push(b as char)
                }
                _ => name.push_str(&format!("%{b:02x}")),
            }
        }
        // `.` and `..` are the only all-dot names that mean something.
        if name.bytes().all(|b| b == b'.') {
            name = name.replace('.', "%2e");
        }
        self.root.join(name)
    }

    fn write_new(path: &Path, value: &[u8], create_new: bool) -> std::io::Result<()> {
        use std::io::Write;
        let mut options = std::fs::OpenOptions::new();
        options.write(true);
        if create_new {
            options.create_new(true);
        } else {
            options.create(true).truncate(true);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path)?;
        file.write_all(value)?;
        file.sync_all()
    }
}

#[async_trait]
impl KvStore for DirKv {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match tokio::fs::read(self.path(key)).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(store_error("read", e)),
        }
    }

    async fn put(&self, key: &str, value: &[u8], _ttl: Option<Duration>) -> Result<()> {
        let path = self.path(key);
        let tmp = path.with_extension(format!("tmp{}", std::process::id()));
        let value = value.to_vec();
        tokio::task::spawn_blocking(move || {
            Self::write_new(&tmp, &value, false)?;
            // Rename is atomic: a reader never sees half a certificate.
            std::fs::rename(&tmp, &path)
        })
        .await
        .map_err(|e| store_error("write", e))?
        .map_err(|e| store_error("write", e))
    }

    async fn put_if_absent(&self, key: &str, value: &[u8], _ttl: Option<Duration>) -> Result<bool> {
        let path = self.path(key);
        let value = value.to_vec();
        let created = tokio::task::spawn_blocking(move || Self::write_new(&path, &value, true))
            .await
            .map_err(|e| store_error("write", e))?;
        match created {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(e) => Err(store_error("write", e)),
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        match tokio::fs::remove_file(self.path(key)).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(store_error("delete", e)),
        }
    }
}

// ---------------------------------------------------------------------------
// Redis
// ---------------------------------------------------------------------------

#[cfg(feature = "redis-registry")]
pub use redis_impl::RedisKv;

#[cfg(feature = "redis-registry")]
mod redis_impl {
    use std::time::Duration;

    use async_trait::async_trait;
    use redis::aio::ConnectionManager;
    use redis::AsyncCommands;

    use super::{store_error, KvStore};
    use crate::Result;

    /// A store on the same Redis as the routing table, under its own prefix.
    #[derive(Clone)]
    pub struct RedisKv {
        conn: ConnectionManager,
        prefix: String,
    }

    impl std::fmt::Debug for RedisKv {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("RedisKv")
                .field("prefix", &self.prefix)
                .finish_non_exhaustive()
        }
    }

    impl RedisKv {
        /// Connects to `url`; keys are stored as `{prefix}kv:{key}`.
        ///
        /// # Errors
        /// Fails if the initial connection cannot be established.
        pub async fn connect(url: &str, prefix: impl Into<String>) -> Result<Self> {
            let client = redis::Client::open(url).map_err(|e| store_error("connect", e))?;
            let conn = ConnectionManager::new(client)
                .await
                .map_err(|e| store_error("connect", e))?;
            Ok(Self {
                conn,
                prefix: prefix.into(),
            })
        }

        fn key(&self, key: &str) -> String {
            format!("{}kv:{key}", self.prefix)
        }
    }

    fn ttl_ms(ttl: Duration) -> u64 {
        u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX).max(1)
    }

    #[async_trait]
    impl KvStore for RedisKv {
        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
            let mut conn = self.conn.clone();
            conn.get(self.key(key))
                .await
                .map_err(|e| store_error("GET", e))
        }

        async fn put(&self, key: &str, value: &[u8], ttl: Option<Duration>) -> Result<()> {
            let mut conn = self.conn.clone();
            let key = self.key(key);
            match ttl {
                Some(ttl) => conn.pset_ex::<_, _, ()>(key, value, ttl_ms(ttl)).await,
                None => conn.set::<_, _, ()>(key, value).await,
            }
            .map_err(|e| store_error("SET", e))
        }

        async fn put_if_absent(
            &self,
            key: &str,
            value: &[u8],
            ttl: Option<Duration>,
        ) -> Result<bool> {
            let mut conn = self.conn.clone();
            let mut cmd = redis::cmd("SET");
            cmd.arg(self.key(key)).arg(value).arg("NX");
            if let Some(ttl) = ttl {
                cmd.arg("PX").arg(ttl_ms(ttl));
            }
            let reply: Option<String> = cmd
                .query_async(&mut conn)
                .await
                .map_err(|e| store_error("SET NX", e))?;
            Ok(reply.is_some())
        }

        async fn delete(&self, key: &str) -> Result<()> {
            let mut conn = self.conn.clone();
            conn.del::<_, ()>(self.key(key))
                .await
                .map_err(|e| store_error("DEL", e))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn exercise(store: &dyn KvStore) {
        assert_eq!(store.get("a").await.unwrap(), None);
        store.put("a", b"one", None).await.unwrap();
        assert_eq!(store.get("a").await.unwrap().as_deref(), Some(&b"one"[..]));
        store.put("a", b"two", None).await.unwrap();
        assert_eq!(store.get("a").await.unwrap().as_deref(), Some(&b"two"[..]));

        assert!(!store.put_if_absent("a", b"three", None).await.unwrap());
        assert!(store.put_if_absent("b", b"first", None).await.unwrap());
        assert!(!store.put_if_absent("b", b"second", None).await.unwrap());
        assert_eq!(
            store.get("b").await.unwrap().as_deref(),
            Some(&b"first"[..])
        );

        store.delete("a").await.unwrap();
        store.delete("a").await.unwrap();
        assert_eq!(store.get("a").await.unwrap(), None);
    }

    #[tokio::test]
    async fn memory_store_semantics() {
        exercise(&MemoryKv::new()).await;
    }

    #[tokio::test]
    async fn directory_store_semantics() {
        let dir = std::env::temp_dir().join(format!("norupo-kv-{}", crate::ids::session_id()));
        let store = DirKv::open(&dir).unwrap();
        exercise(&store).await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn memory_entries_expire() {
        let store = MemoryKv::new();
        store
            .put("t", b"x", Some(Duration::from_millis(20)))
            .await
            .unwrap();
        assert!(store.get("t").await.unwrap().is_some());
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(store.get("t").await.unwrap().is_none());
        // An expired entry no longer blocks a lock.
        assert!(store.put_if_absent("t", b"y", None).await.unwrap());
    }

    #[test]
    fn hostile_keys_stay_inside_the_store_directory() {
        let store = DirKv {
            root: PathBuf::from("/var/lib/norupo"),
        };
        for key in ["../../etc/passwd", "cert:..", "a/b", "..", "cert:\0x"] {
            let path = store.path(key);
            assert_eq!(path.parent(), Some(Path::new("/var/lib/norupo")), "{key}");
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(
                !name.contains('/') && name != ".." && name != ".",
                "{key} -> {name}"
            );
        }
        assert_eq!(
            store.path("cert:api.example.com").file_name().unwrap(),
            "cert%3aapi.example.com"
        );
    }
}
