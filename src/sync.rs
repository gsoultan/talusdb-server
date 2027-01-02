//! The sync listener: TaloraDB nodes and hubs connect here and stream their
//! logs with the engine's own protocol.
//!
//! `talora-hub` does the receiving. This module decides, before the hub sees
//! a connection, which tenant it belongs to and whether the key may use the
//! node id it claims. A connection introduces itself once: a second
//! introduction, which could name another node, ends it.
//!
//! With a certificate configured, every connection must use TLS, and a key
//! is read only from inside it.

use std::cell::Cell;
use std::collections::HashMap;
use std::io::{self, BufReader, BufWriter, Cursor, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use talora::ship::proto::{self, ErrorCode, Message};
use talora::ship::tls::{self, ServerConfig};

use crate::config::Scope;
use crate::http::{Access, App};

/// A new connection must set up TLS and introduce itself within this time.
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// A silent node is disconnected after this time; it reconnects when it has
/// something to send.
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);
/// Length and checksum in front of each message.
const HEADER: usize = 8;
/// Longest introduction: a key, a node id and a few numbers.
const MAX_HELLO: usize = proto::MAX_TOKEN + proto::MAX_NODE + 64;

type Streams = Arc<Mutex<HashMap<u64, TcpStream>>>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The running sync listener.
#[derive(Debug)]
pub struct SyncServer {
    addr: SocketAddr,
    app: Arc<App>,
    stop: Arc<AtomicBool>,
    streams: Streams,
    thread: JoinHandle<()>,
}

impl SyncServer {
    /// Starts accepting on `listener`, only over TLS if `tls` is given.
    pub fn start(app: Arc<App>, listener: TcpListener, tls: Option<Arc<ServerConfig>>) -> io::Result<Self> {
        let addr = listener.local_addr()?;
        let stop: Arc<AtomicBool> = Arc::default();
        let streams = Streams::default();
        let thread = {
            let (app, stop, streams) = (Arc::clone(&app), Arc::clone(&stop), Arc::clone(&streams));
            std::thread::Builder::new()
                .name("talorad-sync".into())
                .spawn(move || accept(&app, &listener, tls.as_ref(), &stop, &streams))?
        };
        Ok(Self { addr, app, stop, streams, thread })
    }

    /// The address it listens on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stops accepting, disconnects every node and waits (a few seconds at
    /// most) for messages being stored. Nodes send the rest again later.
    pub fn stop(self) {
        self.stop.store(true, Ordering::Release);
        // Wakes the accept call.
        let mut to = self.addr;
        if to.ip().is_unspecified() {
            to.set_ip(match to {
                SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
            });
        }
        if TcpStream::connect_timeout(&to, Duration::from_secs(1)).is_ok() {
            let _ = self.thread.join();
        }
        for s in lock(&self.streams).values() {
            let _ = s.shutdown(Shutdown::Both);
        }
        let until = Instant::now() + Duration::from_secs(5);
        while self.app.sync_connections.used() > 0 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn accept(
    app: &Arc<App>,
    listener: &TcpListener,
    tls: Option<&Arc<ServerConfig>>,
    stop: &AtomicBool,
    streams: &Streams,
) {
    let mut id = 0;
    loop {
        let conn = listener.accept();
        if stop.load(Ordering::Acquire) {
            return;
        }
        let stream = match conn {
            Ok((s, _)) => s,
            Err(e) => {
                // Out of file descriptors, for example: wait for some to
                // free up instead of ending the listener.
                eprintln!("talorad: sync accept failed: {e}");
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
        };
        let Some(slot) = app.sync_connections.take(1) else { continue };
        let Ok(copy) = stream.try_clone() else { continue };
        id += 1;
        let conn_id = id;
        lock(streams).insert(conn_id, copy);
        let (app, open, tls) = (Arc::clone(app), Arc::clone(streams), tls.cloned());
        let spawned = std::thread::Builder::new().name("talorad-sync-conn".into()).spawn(move || {
            let peer = stream.peer_addr();
            if let Err(e) = serve(&app, stream, tls)
                && !matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::ConnectionReset)
            {
                match peer {
                    Ok(p) => eprintln!("talorad: sync connection from {p} ended: {e}"),
                    Err(_) => eprintln!("talorad: sync connection ended: {e}"),
                }
            }
            lock(&open).remove(&conn_id);
            drop(slot);
        });
        if spawned.is_err() {
            lock(streams).remove(&conn_id);
        }
    }
}

/// A connection whose reads must all finish by `until`, if that is set. A
/// timeout per read alone would let a client that sends a byte now and then
/// hold its slot for hours without a key.
struct Socket {
    stream: TcpStream,
    until: Cell<Option<Instant>>,
}

impl Socket {
    /// The client is known: from now on only silence ends the connection.
    fn admitted(&self) -> io::Result<()> {
        self.until.set(None);
        self.stream.set_read_timeout(Some(IDLE_TIMEOUT))
    }
}

impl Read for &Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if let Some(until) = self.until.get() {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            self.stream.set_read_timeout(Some(left))?;
        }
        (&self.stream).read(buf)
    }
}

impl Write for &Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&self.stream).write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&self.stream).flush()
    }
}

fn serve(app: &App, stream: TcpStream, tls: Option<Arc<ServerConfig>>) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    let sock = Socket { stream, until: Cell::new(Some(Instant::now() + HELLO_TIMEOUT)) };
    match tls {
        None => receive(app, &sock, &sock, &sock),
        Some(t) => {
            let s = tls::accept(t, &sock)?;
            receive(app, &sock, &s, &s)
        }
    }
}

/// Checks the introduction read from `r`, then hands over to the hub.
fn receive(app: &App, sock: &Socket, r: impl Read, w: impl Write) -> io::Result<()> {
    let (mut r, mut w) = (BufReader::new(r), BufWriter::new(w));
    let hello = read_hello(&mut r)?;
    let access = match admit(app, &hello) {
        Ok(a) => a,
        Err((code, why)) => {
            let m = Message::Error { code, message: why.as_bytes() };
            proto::write_message(&mut w, &m, &mut Vec::new())?;
            return Err(io::Error::new(code.kind(), why));
        }
    };
    let Some(tenant) = &access.tenant else { return Ok(()) };
    sock.admitted()?;
    let hub = if access.relay { &tenant.relays } else { &tenant.nodes };
    hub.handle(OneHello::new(hello, r), w)
}

/// Reads the first message without trusting its length.
fn read_hello(r: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut msg = vec![0u8; HEADER];
    r.read_exact(&mut msg)?;
    let len = body_len(&msg);
    if len == 0 || len > MAX_HELLO {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not a TaloraDB sync client"));
    }
    r.take(len as u64).read_to_end(&mut msg)?;
    Ok(msg)
}

fn body_len(header: &[u8]) -> usize {
    header.first_chunk::<4>().map_or(0, |b| u32::from_le_bytes(*b) as usize)
}

/// Finds the key of a first message and checks that it may sync as the node
/// it names.
fn admit<'a>(app: &'a App, hello: &[u8]) -> Result<&'a Access, (ErrorCode, &'static str)> {
    let mut buf = Vec::new();
    let msg = proto::read_message(&mut Cursor::new(hello), &mut buf)
        .map_err(|_| (ErrorCode::BadRequest, "malformed message"))?;
    let Message::Hello { token, node, .. } = msg else {
        return Err((ErrorCode::BadRequest, "expected hello"));
    };
    let access = app
        .access(token)
        .filter(|a| a.scopes.contains(&Scope::Sync))
        .ok_or((ErrorCode::Unauthorized, "bad token"))?;
    if access.node.as_deref().map(str::as_bytes) != Some(node) {
        return Err((ErrorCode::Unauthorized, "this token belongs to another node id"));
    }
    Ok(access)
}

/// Passes on the checked first message and everything after it, and fails
/// on another message of the same type.
struct OneHello<R> {
    inner: R,
    /// Type byte of the introduction.
    hello: u8,
    /// Bytes read ahead, and how many of them were passed on.
    ahead: Vec<u8>,
    at: usize,
    /// Bytes of the current message still in `inner`.
    left: usize,
}

impl<R: Read> OneHello<R> {
    fn new(first: Vec<u8>, inner: R) -> Self {
        let hello = first.get(HEADER).copied().unwrap_or_default();
        Self { inner, hello, ahead: first, at: 0, left: 0 }
    }
}

impl<R: Read> Read for OneHello<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.at == self.ahead.len() && self.left == 0 {
            // The next message: its header and type byte.
            let mut head = [0u8; HEADER + 1];
            let (first, rest) = head.split_at_mut(1);
            if self.inner.read(first)? == 0 {
                return Ok(0);
            }
            self.inner.read_exact(rest)?;
            let [.., kind] = head;
            let len = body_len(&head);
            if len == 0 || kind == self.hello {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected message"));
            }
            self.ahead.clear();
            self.ahead.extend_from_slice(&head);
            self.at = 0;
            self.left = len - 1;
        }
        if let Some(mut have) = self.ahead.get(self.at..).filter(|h| !h.is_empty()) {
            let n = have.read(out)?;
            self.at += n;
            return Ok(n);
        }
        let max = out.len().min(self.left);
        let n = self.inner.read(out.get_mut(..max).unwrap_or_default())?;
        self.left -= n;
        Ok(n)
    }
}
