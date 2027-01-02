//! Starts and stops the server.

use std::cell::Cell;
use std::net::SocketAddr;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto;
use kinetio::compat::HyperExecutor;
use kinetio::io::PollStream;
use kinetio::net::{TcpListener, TcpStream};
use kinetio::sync::{CancellationToken, mpsc};
use talora::ship::tls::server_config;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::config::Config;
use crate::http::{self, App};
use crate::net::{Activity, Timed};
use crate::store::Store;
use crate::sync::SyncServer;
use crate::{Error, Result};

/// Requests running when the server stops get this long to finish.
const DRAIN: Duration = Duration::from_secs(10);
/// A client may take this long over the TLS handshake.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// gRPC calls one connection may have open.
const STREAMS: u32 = 100;
/// Bytes a gRPC client may send before the server has read them.
const WINDOW: u32 = 1 << 20;

/// A running server.
#[derive(Debug)]
pub struct Server {
    app: Arc<App>,
    addr: SocketAddr,
    sync: Option<SyncServer>,
    stop: Vec<mpsc::Sender<()>>,
    thread: JoinHandle<std::io::Result<()>>,
}

fn tls(cert: &Path, key: &Path) -> Result<TlsAcceptor> {
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(Iterator::collect::<std::result::Result<Vec<_>, _>>)
        .map_err(|e| Error::new(cert.display(), e))?;
    let key_der = PrivateKeyDer::from_pem_file(key).map_err(|e| Error::new(key.display(), e))?;
    let mut config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::new("TLS", e))?
        .with_no_client_auth()
        .with_single_cert(chain, key_der)
        .map_err(|e| Error::new("TLS certificate", e))?;
    // The first one the client also knows is used, so only clients that need
    // HTTP/2, which are gRPC clients, get it.
    config.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

impl Server {
    /// Opens the databases and starts listening.
    pub fn start(cfg: &Config) -> Result<Self> {
        let acceptor = match (&cfg.http.tls_cert, &cfg.http.tls_key) {
            (Some(c), Some(k)) => Some(tls(c, k)?),
            _ => None,
        };
        let sync_tls = match cfg.sync.as_ref().map(|s| (&s.tls_cert, &s.tls_key)) {
            Some((Some(c), Some(k))) => Some(server_config(c, k).map_err(|e| Error::new("sync", e))?),
            _ => None,
        };
        let app = Arc::new(App::new(cfg, Store::open(cfg)?)?);

        // Every core gets its own listener on the one port. All are bound
        // here, so a port in use stops the start.
        let cores = match cfg.http.cores {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()).min(4),
            n => n,
        };
        let bind = |a| TcpListener::bind_reuseport(a).map_err(|e| Error::new(format!("http: {a}"), e));
        let first = bind(cfg.http.listen)?;
        let addr = first.local_addr().map_err(|e| Error::new("http", e))?;
        let mut listeners = vec![first];
        while listeners.len() < cores {
            listeners.push(bind(addr)?);
        }
        let sync = match &cfg.sync {
            None => None,
            Some(s) => Some(
                std::net::TcpListener::bind(s.listen)
                    .and_then(|l| SyncServer::start(Arc::clone(&app), l, sync_tls))
                    .map_err(|e| Error::new(format!("sync: {}", s.listen), e))?,
            ),
        };

        let (mut stop, mut slots) = (Vec::new(), Vec::new());
        for l in listeners {
            let (tx, rx) = mpsc::channel(1);
            stop.push(tx);
            slots.push(Mutex::new(Some((l, rx))));
        }
        let shared = Arc::clone(&app);
        let thread = std::thread::Builder::new()
            .name("talorad-http".into())
            .spawn(move || {
                // Not pinned: the engine's threads share these CPUs.
                let rt = kinetio::Builder::new().workers(cores).pin_cores(false);
                rt.run(|core| {
                    let slot =
                        slots.get(core).and_then(|s| s.lock().unwrap_or_else(PoisonError::into_inner).take());
                    let (app, acceptor) = (Arc::clone(&shared), acceptor.clone());
                    async move {
                        if let Some((listener, stop)) = slot {
                            run_core(app, acceptor, listener, stop).await;
                        }
                    }
                })
                .map(|_| ())
            })
            .map_err(|e| Error::new("http", e))?;
        Ok(Self { app, addr, sync, stop, thread })
    }

    /// The HTTP address.
    pub fn http_addr(&self) -> SocketAddr {
        self.addr
    }

    /// The sync address, if sync is on.
    pub fn sync_addr(&self) -> Option<SocketAddr> {
        self.sync.as_ref().map(SyncServer::addr)
    }

    /// The shared state.
    pub fn app(&self) -> &App {
        &self.app
    }

    /// Stops accepting, lets running requests finish (up to 10 seconds),
    /// disconnects nodes and moves everything in memory to data files.
    pub fn stop(self) -> Result<()> {
        for tx in &self.stop {
            let _ = tx.try_send(());
        }
        let http = self.thread.join();
        self.app.stopping.store(true, Ordering::Relaxed);
        if let Some(s) = self.sync {
            s.stop();
        }
        self.app.store.flush()?;
        match http {
            Ok(r) => r.map_err(|e| Error::new("http", e)),
            Err(_) => Err("an http thread panicked".into()),
        }
    }
}

/// Counts a core's open connections.
struct Open(Rc<Cell<usize>>);

impl Open {
    fn new(n: &Rc<Cell<usize>>) -> Self {
        n.set(n.get() + 1);
        Self(Rc::clone(n))
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
    }
}

async fn run_core(
    app: Arc<App>,
    acceptor: Option<TlsAcceptor>,
    listener: TcpListener,
    mut stop: mpsc::Receiver<()>,
) {
    let closing = CancellationToken::new();
    let open = Rc::new(Cell::new(0));
    let accept = async {
        loop {
            let stream = match listener.accept().await {
                Ok((s, _)) => s,
                Err(e) => {
                    // Out of file descriptors, for example: wait for some to
                    // free up instead of spinning.
                    eprintln!("talorad: accept failed: {e}");
                    kinetio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            // Over the limit: closed at once.
            let Some(slot) = app.connections.take(1) else { continue };
            let guard = (slot, Open::new(&open));
            let (app, acceptor, closing) = (Arc::clone(&app), acceptor.clone(), closing.child_token());
            drop(kinetio::spawn(async move {
                let _guard = guard;
                connection(app, acceptor, stream, closing).await;
            }));
        }
    };
    kinetio::select! {
        _s = stop.recv() => (),
        () = accept => (),
    }
    drop(listener);
    closing.cancel();
    let until = Instant::now() + DRAIN;
    while open.get() > 0 && Instant::now() < until {
        kinetio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn connection(
    app: Arc<App>,
    acceptor: Option<TlsAcceptor>,
    stream: TcpStream,
    closing: CancellationToken,
) {
    let _ = stream.set_nodelay(true);
    let stream = PollStream::new(stream);
    match acceptor {
        None => requests(app, stream, closing).await,
        Some(a) => {
            if let Ok(Ok(s)) = kinetio::time::timeout(HANDSHAKE, a.accept(stream)).await {
                requests(app, s, closing).await;
            }
        }
    }
}

async fn requests<S>(app: Arc<App>, stream: S, closing: CancellationToken)
where
    S: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let activity = Activity::default();
    let io = TokioIo::new(Timed::new(stream, activity.clone()));
    let service = service_fn(move |req| {
        let (app, activity) = (Arc::clone(&app), activity.clone());
        async move { Ok::<_, std::convert::Infallible>(http::serve(app, activity, req).await) }
    });
    // HTTP/1.1, or HTTP/2 if the client opens with its preface.
    let mut builder = auto::Builder::new(HyperExecutor);
    builder
        .http2()
        .max_concurrent_streams(STREAMS)
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(WINDOW);
    let mut conn = std::pin::pin!(builder.serve_connection(io, service));
    // Errors here are the client's: gone, too slow, or not speaking HTTP.
    let finished = kinetio::select! {
        _r = conn.as_mut() => true,
        () = closing.cancelled() => false,
    };
    if !finished {
        conn.as_mut().graceful_shutdown();
        let _ = conn.await;
    }
}
