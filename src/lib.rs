//! talorad, the TaloraDB server: one process that receives logs from log
//! shippers over HTTP and OpenTelemetry, and from TaloraDB nodes and hubs over the sync
//! protocol, and answers typed queries over HTTP.
//!
//! Network I/O runs on kinetio cores. Everything that touches the engine
//! runs on blocking threads, so a heavy query never stalls a core. Each
//! tenant is its own database, opened only by this process.

pub mod config;
pub mod gate;
pub mod http;
pub mod ingest;
mod net;
pub mod otlp;
pub mod query;
pub mod server;
pub mod store;
pub mod sync;
pub mod timefmt;

/// A failure that stops the server from starting, in words for the operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl Error {
    /// An error with `context` in front of its cause.
    pub fn new(context: impl core::fmt::Display, cause: impl core::fmt::Display) -> Self {
        Self(format!("{context}: {cause}"))
    }
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}

/// Result alias for startup and shutdown.
pub type Result<T> = core::result::Result<T, Error>;
