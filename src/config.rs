//! The configuration file (TOML), checked in full before anything starts.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::{Error, Result};

/// Everything the server needs to start.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Folder all data lives in. One server at a time may use it.
    pub data_dir: PathBuf,
    /// The HTTP listener (ingest and queries).
    #[serde(default)]
    pub http: Http,
    /// The sync listener for TaloraDB nodes and hubs. Off if absent.
    pub sync: Option<Sync>,
    /// Engine settings, the same for every tenant.
    #[serde(default)]
    pub storage: Storage,
    /// Bounds on what clients can make the server do.
    #[serde(default)]
    pub limits: Limits,
    /// Tenants. Each is a separate database.
    #[serde(default, rename = "tenant")]
    pub tenants: Vec<Tenant>,
    /// API keys.
    #[serde(default, rename = "key")]
    pub keys: Vec<Key>,
}

/// The HTTP listener.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Http {
    /// Address to listen on.
    pub listen: SocketAddr,
    /// PEM certificate chain. Set together with `tls_key` for HTTPS.
    pub tls_cert: Option<PathBuf>,
    /// PEM private key.
    pub tls_key: Option<PathBuf>,
    /// Allow a public address without TLS (keys and logs then travel
    /// unencrypted). For use behind a TLS proxy or a private tunnel.
    pub allow_plaintext: bool,
    /// Network threads. 0 means one per CPU, at most 4.
    pub cores: usize,
}

impl Default for Http {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8443)),
            tls_cert: None,
            tls_key: None,
            allow_plaintext: false,
            cores: 0,
        }
    }
}

/// The sync listener.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sync {
    /// Address to listen on.
    pub listen: SocketAddr,
    /// PEM certificate chain. Set together with `tls_key`; nodes then connect
    /// with `tls://`. May be the same files as for HTTP.
    pub tls_cert: Option<PathBuf>,
    /// PEM private key.
    pub tls_key: Option<PathBuf>,
    /// Allow a public address without TLS (keys and logs then travel
    /// unencrypted). For use inside a private tunnel.
    #[serde(default)]
    pub allow_plaintext: bool,
    /// Most nodes connected at once. Each takes one thread.
    #[serde(default = "default_sync_connections")]
    pub max_connections: usize,
}

fn default_sync_connections() -> usize {
    1024
}

/// Engine settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Storage {
    /// Write lanes per tenant, fixed when a tenant is first created. 0 means
    /// the engine's default (one per CPU, at most 8).
    pub shards: usize,
    /// Size of one in-memory buffer in MiB. A tenant can use up to three
    /// per shard.
    pub buffer_mib: usize,
}

impl Default for Storage {
    fn default() -> Self {
        Self { shards: 0, buffer_mib: 32 }
    }
}

/// Bounds on what clients can make the server do.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Limits {
    /// HTTP connections open at once.
    pub max_connections: usize,
    /// Largest request body as sent, in bytes.
    pub max_body_bytes: usize,
    /// Largest request body after decompression, in bytes.
    pub max_decompressed_bytes: u64,
    /// Longest single log line (one JSON object), in bytes.
    pub max_line_bytes: usize,
    /// Bytes of request bodies held in memory at once, over all clients.
    pub max_inflight_bytes: usize,
    /// Ingest requests being stored at once.
    pub max_writes: usize,
    /// Queries running at once.
    pub max_queries: usize,
    /// Most rows one query returns.
    pub max_rows: u64,
    /// Longest a query may run, in seconds.
    pub query_timeout_secs: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_connections: 4096,
            max_body_bytes: 16 << 20,
            max_decompressed_bytes: 128 << 20,
            max_line_bytes: 1 << 20,
            max_inflight_bytes: 256 << 20,
            max_writes: 64,
            max_queries: 16,
            max_rows: 100_000,
            query_timeout_secs: 30,
        }
    }
}

/// One tenant.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tenant {
    /// Name, also its folder: lower-case letters, digits, `-` and `_`.
    pub name: String,
    /// Delete data older than this, such as `30d` or `12h`. Default: keep.
    pub retention: Option<String>,
    /// Delete the oldest data past this many bytes. Default: no limit.
    pub max_disk_bytes: Option<u64>,
}

impl Tenant {
    /// `retention` as a duration.
    pub fn retention(&self) -> Result<Option<Duration>> {
        self.retention.as_deref().map(parse_duration).transpose()
    }
}

/// What a key may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    /// Send logs over HTTP.
    Write,
    /// Run queries.
    Read,
    /// Connect as a TaloraDB node or hub.
    Sync,
    /// Read `/metrics`, which covers every tenant.
    Metrics,
}

/// One API key. The file holds only the key's hash.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Key {
    /// Name for people.
    pub name: String,
    /// `sha256:` and 64 hex digits, as `talorad key` prints it.
    pub hash: String,
    /// The tenant it belongs to. Only a pure `metrics` key has none.
    pub tenant: Option<String>,
    /// What it may do.
    pub scopes: Vec<Scope>,
    /// For `sync`: the only node id that may connect with this key.
    pub node: Option<String>,
    /// For `sync`: the node is a hub that passes on other nodes' rows, which
    /// already carry their `node` field. Without this, every row is marked
    /// with this key's node id.
    #[serde(default)]
    pub relay: bool,
}

/// A key's SHA-256.
pub type KeyHash = [u8; 32];

/// Hashes a key. Keys are 256 random bits, so a plain hash cannot be guessed
/// back and no slow password hash is needed.
pub fn hash_key(key: &[u8]) -> KeyHash {
    Sha256::digest(key).into()
}

/// Lower-case hex.
pub fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn parse_hash(s: &str) -> Option<KeyHash> {
    let h = s.strip_prefix("sha256:")?;
    if h.len() != 64 || !h.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(h.get(i * 2..i * 2 + 2)?, 16).ok()?;
    }
    Some(out)
}

/// Makes a new random key. Returns the key and the `hash` line for the
/// configuration file.
pub fn new_key() -> Result<(String, String)> {
    let mut b = [0u8; 32];
    getrandom::fill(&mut b).map_err(|e| Error::new("could not get random bytes", e))?;
    let key = format!("tk_{}", hex(&b));
    let hash = format!("sha256:{}", hex(&hash_key(key.as_bytes())));
    Ok((key, hash))
}

/// Parses `90s`, `15m`, `12h`, `30d` or `4w`.
pub fn parse_duration(s: &str) -> Result<Duration> {
    let bad = || Error(format!("{s:?} is not a duration such as 12h or 30d"));
    let split = s.find(|c: char| !c.is_ascii_digit()).ok_or_else(bad)?;
    let (n, unit) = s.split_at(split);
    let n: u64 = n.parse().map_err(|_| bad())?;
    let unit = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        "w" => 604_800,
        _ => return Err(bad()),
    };
    match n.checked_mul(unit) {
        Some(secs) if secs > 0 => Ok(Duration::from_secs(secs)),
        _ => Err(bad()),
    }
}

fn valid_name(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

impl Config {
    /// Reads and checks the file at `path`.
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).map_err(|e| Error::new(path.display(), e))?;
        Self::parse(&text).map_err(|e| Error::new(path.display(), e))
    }

    /// Parses and checks configuration text.
    pub fn parse(text: &str) -> Result<Self> {
        let c: Self = toml::from_str(text).map_err(|e| Error(e.to_string()))?;
        c.key_map()?;
        c.check()?;
        Ok(c)
    }

    /// The keys by hash.
    pub fn key_map(&self) -> Result<HashMap<KeyHash, &Key>> {
        let mut map = HashMap::with_capacity(self.keys.len());
        for k in &self.keys {
            let hash = parse_hash(&k.hash)
                .ok_or_else(|| Error(format!("key {:?}: hash must be sha256: and 64 hex digits", k.name)))?;
            if let Some(other) = map.insert(hash, k) {
                return Err(Error(format!("keys {:?} and {:?} are the same key", other.name, k.name)));
            }
        }
        Ok(map)
    }

    fn check(&self) -> Result<()> {
        if self.http.tls_cert.is_some() != self.http.tls_key.is_some() {
            return Err("http: set tls_cert and tls_key together".into());
        }
        if self.http.tls_cert.is_none() && !self.http.allow_plaintext && !self.http.listen.ip().is_loopback()
        {
            return Err(Error(format!(
                "http: {} is reachable from other machines but has no TLS. Set tls_cert and tls_key, \
                 or allow_plaintext = true behind a TLS proxy or private tunnel",
                self.http.listen
            )));
        }
        if let Some(s) = &self.sync {
            if s.tls_cert.is_some() != s.tls_key.is_some() {
                return Err("sync: set tls_cert and tls_key together".into());
            }
            if s.tls_cert.is_none() && !s.allow_plaintext && !s.listen.ip().is_loopback() {
                return Err(Error(format!(
                    "sync: {} is reachable from other machines but has no TLS. Set tls_cert and tls_key, \
                     or allow_plaintext = true inside a private tunnel",
                    s.listen
                )));
            }
            if s.max_connections == 0 {
                return Err("sync: max_connections must be above 0".into());
            }
        }
        if !(8..=1024).contains(&self.storage.buffer_mib) {
            return Err("storage: buffer_mib must be 8 to 1024".into());
        }
        if self.storage.shards > 256 {
            return Err("storage: shards must be at most 256".into());
        }
        let l = &self.limits;
        let positive = [
            ("max_connections", l.max_connections as u64),
            ("max_body_bytes", l.max_body_bytes as u64),
            ("max_decompressed_bytes", l.max_decompressed_bytes),
            ("max_writes", l.max_writes as u64),
            ("max_queries", l.max_queries as u64),
            ("max_rows", l.max_rows),
            ("query_timeout_secs", l.query_timeout_secs),
        ];
        if let Some((name, _)) = positive.iter().find(|(_, v)| *v == 0) {
            return Err(Error(format!("limits: {name} must be above 0")));
        }
        if !(1..=4 << 20).contains(&l.max_line_bytes) {
            return Err("limits: max_line_bytes must be 1 to 4194304".into());
        }
        if l.max_inflight_bytes < l.max_body_bytes {
            return Err("limits: max_inflight_bytes must be at least max_body_bytes".into());
        }

        let mut tenants = HashSet::new();
        for t in &self.tenants {
            if !valid_name(&t.name) {
                return Err(Error(format!(
                    "tenant {:?}: use 1 to 64 lower-case letters, digits, - and _",
                    t.name
                )));
            }
            if !tenants.insert(t.name.as_str()) {
                return Err(Error(format!("tenant {:?} is listed twice", t.name)));
            }
            t.retention().map_err(|e| Error::new(format!("tenant {:?}: retention", t.name), e))?;
        }
        if tenants.is_empty() {
            return Err("add at least one [[tenant]]".into());
        }

        for k in &self.keys {
            let at = |why: &str| Error(format!("key {:?}: {why}", k.name));
            if k.scopes.is_empty() {
                return Err(at("needs at least one scope"));
            }
            match &k.tenant {
                Some(t) if !tenants.contains(t.as_str()) => {
                    return Err(at(&format!("tenant {t:?} does not exist")));
                }
                None if k.scopes.iter().any(|s| *s != Scope::Metrics) => return Err(at("needs a tenant")),
                _ => {}
            }
            if k.scopes.contains(&Scope::Sync) {
                match &k.node {
                    Some(n) if (1..=255).contains(&n.len()) => {}
                    _ => return Err(at("a sync key needs node, the id of the node that uses it")),
                }
            } else if k.node.is_some() || k.relay {
                return Err(at("node and relay are only for sync keys"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";

    fn parse(extra: &str) -> Result<Config> {
        Config::parse(&format!("data_dir = '/d'\n{extra}"))
    }

    fn rejects(extra: &str, why: &str) {
        let e = parse(extra).unwrap_err().to_string();
        assert!(e.contains(why), "{e}");
    }

    #[test]
    fn example_file_is_valid() {
        Config::parse(include_str!("../talorad.example.toml")).unwrap();
    }

    #[test]
    fn unsafe_or_inconsistent_settings_are_refused() {
        let t = "[[tenant]]\nname = 'a'\n";
        parse(t).unwrap();
        rejects("", "at least one");
        rejects(&format!("[http]\nlisten = '0.0.0.0:1'\n{t}"), "no TLS");
        parse(&format!("[http]\nlisten = '0.0.0.0:1'\nallow_plaintext = true\n{t}")).unwrap();
        rejects(&format!("[http]\ntls_cert = 'x'\n{t}"), "together");
        rejects(&format!("[sync]\nlisten = '0.0.0.0:1'\n{t}"), "sync: 0.0.0.0:1 is reachable");
        rejects(&format!("[sync]\nlisten = '0.0.0.0:1'\ntls_key = 'x'\n{t}"), "together");
        parse(&format!("[sync]\nlisten = '0.0.0.0:1'\ntls_cert = 'x'\ntls_key = 'x'\n{t}")).unwrap();
        parse(&format!("[sync]\nlisten = '0.0.0.0:1'\nallow_plaintext = true\n{t}")).unwrap();
        rejects(&format!("[limits]\nmax_rows = 0\n{t}"), "max_rows");
        rejects(&format!("[limits]\ntypo = 0\n{t}"), "typo");
        rejects(&format!("{t}{t}"), "twice");
        rejects("[[tenant]]\nname = '../x'\n", "lower-case");
        rejects("[[tenant]]\nname = 'a'\nretention = '5 days'\n", "duration");
    }

    #[test]
    fn keys_are_checked() {
        let key =
            |rest: &str| format!("[[tenant]]\nname = 'a'\n[[key]]\nname = 'k'\nhash = '{HASH}'\n{rest}");
        parse(&key("tenant = 'a'\nscopes = ['read', 'write']")).unwrap();
        parse(&key("scopes = ['metrics']")).unwrap();
        parse(&key("tenant = 'a'\nscopes = ['sync']\nnode = 'n'")).unwrap();
        rejects(&key("scopes = ['read']"), "needs a tenant");
        rejects(&key("tenant = 'b'\nscopes = ['read']"), "does not exist");
        rejects(&key("tenant = 'a'\nscopes = []"), "at least one scope");
        rejects(&key("tenant = 'a'\nscopes = ['sync']"), "needs node");
        rejects(&key("tenant = 'a'\nscopes = ['read']\nrelay = true"), "only for sync");
        rejects("[[tenant]]\nname = 'a'\n[[key]]\nname = 'k'\nhash = 'x'\nscopes = ['metrics']", "64 hex");
        let twice = key("scopes = ['metrics']")
            + &format!("\n[[key]]\nname = 'j'\nhash = '{HASH}'\nscopes = ['metrics']");
        rejects(&twice, "same key");
    }

    #[test]
    fn new_keys_match_their_hash() {
        let (k, h) = new_key().unwrap();
        assert_eq!(parse_hash(&h).unwrap(), hash_key(k.as_bytes()));
        assert_ne!(new_key().unwrap().0, k);
    }
}
