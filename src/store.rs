//! The tenants' databases.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use talora::{Options, RealEnv, Talora};
use talora_hub::{Hub, HubOptions, NodeState};

use crate::config::Config;
use crate::{Error, Result};

/// Counters of one tenant since the server started.
#[derive(Debug, Default)]
pub struct Counters {
    /// Rows stored over HTTP.
    pub rows: AtomicU64,
    /// Lines refused.
    pub rejected: AtomicU64,
    /// Request bytes received over HTTP, as sent.
    pub bytes: AtomicU64,
    /// Queries started.
    pub queries: AtomicU64,
}

impl Counters {
    /// Adds to a counter.
    pub fn add(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }
}

/// One tenant: its database and what syncs into it.
#[derive(Debug)]
pub struct Tenant {
    /// Name.
    pub name: String,
    /// The database.
    pub db: Arc<Talora>,
    /// Receives from nodes and marks their rows with the node's id.
    pub nodes: Hub<RealEnv>,
    /// Receives from hubs, whose rows are already marked. Its positions are
    /// kept apart because both store into the same database.
    pub relays: Hub<RealEnv>,
    /// Counters.
    pub counters: Counters,
}

impl Tenant {
    fn open(dir: &Path, name: &str, opts: Options) -> Result<Self> {
        let at = |e: talora::Error| Error::new(format!("tenant {name:?} in {}", dir.display()), e);
        let db = Arc::new(Talora::open_with(RealEnv::new(), &dir.join("db"), opts).map_err(at)?);
        let hub = |sub: &str, node_field: Option<String>| {
            // Tokens are checked before a connection reaches the hub.
            let o = HubOptions { node_field, ..HubOptions::new(Vec::new()) };
            Hub::open(RealEnv::new(), Arc::clone(&db), &dir.join(sub), o).map_err(at)
        };
        let nodes = hub("nodes", Some("node".into()))?;
        let relays = hub("relays", None)?;
        Ok(Self { name: name.to_owned(), db, nodes, relays, counters: Counters::default() })
    }

    /// Every node and hub that ever synced, with whether it is a hub.
    pub fn synced(&self) -> impl Iterator<Item = (NodeState, bool)> {
        let nodes = self.nodes.nodes().into_iter().map(|n| (n, false));
        nodes.chain(self.relays.nodes().into_iter().map(|n| (n, true)))
    }
}

/// All open tenants, and the lock that keeps a second server out.
#[derive(Debug)]
pub struct Store {
    /// Tenants, in configuration order.
    pub tenants: Vec<Arc<Tenant>>,
    _lock: File,
}

impl Store {
    /// Opens (or creates) every tenant in the configuration.
    pub fn open(cfg: &Config) -> Result<Self> {
        // The engine reads this variable (or its name from before the
        // rename) at open and would send every tenant's data to that hub.
        for var in ["TALORA_HUB", "TALUS_HUB"] {
            if std::env::var_os(var).is_some() {
                return Err(
                    format!("{var} is set: it would forward every tenant to one hub. Unset it").into()
                );
            }
        }
        let dir = &cfg.data_dir;
        std::fs::create_dir_all(dir).map_err(|e| Error::new(dir.display(), e))?;
        let path = dir.join("LOCK");
        let lock = File::create(&path).map_err(|e| Error::new(path.display(), e))?;
        lock.try_lock()
            .map_err(|e| Error::new(format!("{} is in use by another talorad", dir.display()), e))?;

        let mut tenants = Vec::with_capacity(cfg.tenants.len());
        for t in &cfg.tenants {
            let mut opts = Options {
                buffer_bytes: cfg.storage.buffer_mib << 20,
                retention: t.retention()?,
                max_disk_bytes: t.max_disk_bytes,
                ..Options::default()
            };
            if cfg.storage.shards > 0 {
                opts.shards = cfg.storage.shards;
            }
            tenants.push(Arc::new(Tenant::open(&dir.join("tenants").join(&t.name), &t.name, opts)?));
        }
        Ok(Self { tenants, _lock: lock })
    }

    /// Moves everything in memory to data files. The next start is then
    /// quick; skipping this loses nothing, as the log is replayed.
    pub fn flush(&self) -> Result<()> {
        for t in &self.tenants {
            t.db.flush()
                .and_then(|()| t.db.sync())
                .map_err(|e| Error::new(format!("tenant {:?}", t.name), e))?;
        }
        Ok(())
    }
}
