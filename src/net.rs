//! Connection plumbing: timeouts, so that slow or silent clients cannot hold
//! connections, and the response body type.

use std::cell::Cell;
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use hyper::HeaderMap;
use hyper::body::{Bytes, Frame};
use kinetio::sync::mpsc;
use kinetio::time::Sleep;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::query::Message;

/// A connection may wait this long for its next complete request head.
const IDLE: Duration = Duration::from_secs(75);
/// A client may take this long to accept any bytes of a response.
const WRITE_STALL: Duration = Duration::from_secs(30);

/// Which requests a connection is serving. Shared by the connection's
/// stream and its responses, all on one core.
#[derive(Debug, Clone, Default)]
pub(crate) struct Activity(Rc<(Cell<usize>, Cell<u64>)>);

impl Activity {
    /// Marks a request as running until the guard is dropped.
    pub(crate) fn begin(&self) -> Active {
        self.0.0.set(self.0.0.get() + 1);
        self.0.1.set(self.0.1.get() + 1);
        Active(self.clone())
    }
}

/// See [`Activity::begin`].
#[derive(Debug)]
pub(crate) struct Active(Activity);

impl Drop for Active {
    fn drop(&mut self) {
        let (running, _) = &*self.0.0;
        running.set(running.get().saturating_sub(1));
    }
}

/// A stream that fails when its peer is silent between requests, or stops
/// taking a response, for too long.
pub(crate) struct Timed<S> {
    inner: S,
    activity: Activity,
    /// The request count the idle timer was started at.
    epoch: u64,
    idle: Option<Pin<Box<Sleep>>>,
    stall: Option<Pin<Box<Sleep>>>,
}

impl<S> Timed<S> {
    pub(crate) fn new(inner: S, activity: Activity) -> Self {
        Self { inner, activity, epoch: 0, idle: None, stall: None }
    }
}

fn expired(timer: &mut Option<Pin<Box<Sleep>>>, after: Duration, cx: &mut Context<'_>) -> bool {
    let t = timer.get_or_insert_with(|| Box::pin(kinetio::time::sleep(after)));
    t.as_mut().poll(cx).is_ready()
}

impl<S> Timed<S> {
    fn written<T>(&mut self, r: Poll<io::Result<T>>, cx: &mut Context<'_>) -> Poll<io::Result<T>> {
        if r.is_ready() {
            self.stall = None;
        } else if expired(&mut self.stall, WRITE_STALL, cx) {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        r
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Timed<S> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let (running, epoch) = (this.activity.0.0.get(), this.activity.0.1.get());
        if running > 0 || epoch != this.epoch {
            this.epoch = epoch;
            this.idle = None;
        }
        let r = Pin::new(&mut this.inner).poll_read(cx, buf);
        // The timer runs on while bytes trickle in, so a request head sent
        // one byte at a time does not keep the connection.
        if r.is_pending() && running == 0 && expired(&mut this.idle, IDLE, cx) {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        r
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Timed<S> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.written(r, cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.written(r, cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_flush(cx);
        this.written(r, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_shutdown(cx);
        this.written(r, cx)
    }
}

/// A running query's answer.
pub(crate) struct Answer {
    first: Option<Message>,
    rx: mpsc::Receiver<Message>,
    timeout: Pin<Box<Sleep>>,
    done: bool,
}

impl Answer {
    /// Waits for the first chunk, so that a query the engine refuses still
    /// gets a proper status. `None` if nothing came before the deadline.
    pub(crate) async fn start(
        mut rx: mpsc::Receiver<Message>,
        deadline: Instant,
    ) -> Option<Result<Self, talora::Error>> {
        let left = deadline.saturating_duration_since(Instant::now());
        let first = match kinetio::time::timeout(left, rx.recv()).await.ok()?? {
            Message::Refused(e) => return Some(Err(e)),
            m => Some(m),
        };
        let timeout = Box::pin(kinetio::time::sleep_until(deadline));
        Some(Ok(Self { first, rx, timeout, done: false }))
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<Bytes>> {
        if self.done {
            return Poll::Ready(None);
        }
        let next = match self.first.take() {
            Some(m) => Poll::Ready(Some(m)),
            None => self.rx.poll_recv(cx),
        };
        // The worker checks the time only when it finds a row, so a query
        // that matches nothing is ended here.
        let late = self.timeout.as_mut().poll(cx).is_ready();
        match next {
            Poll::Ready(Some(Message::Chunk(b))) => return Poll::Ready(Some(b)),
            Poll::Ready(Some(Message::Last(b))) => {
                self.done = true;
                return Poll::Ready(Some(b));
            }
            Poll::Pending if !late => return Poll::Pending,
            _ => {}
        }
        self.done = true;
        self.rx.close();
        Poll::Ready(Some(Bytes::from_static(if late {
            b"{\"error\":\"the query ran out of time\"}\n"
        } else {
            b"{\"error\":\"the query was cut short\"}\n"
        })))
    }
}

/// A response body. Holds its connection's [`Active`] guard until sent.
pub(crate) struct Body {
    pub(crate) kind: Kind,
    pub(crate) active: Option<Active>,
}

pub(crate) enum Kind {
    Full(Bytes),
    Stream(Answer),
    /// A gRPC answer: one message, then the trailers.
    Grpc(Bytes, Option<HeaderMap>),
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let next = match &mut self.get_mut().kind {
            Kind::Full(b) if b.is_empty() => Poll::Ready(None),
            Kind::Full(b) => Poll::Ready(Some(std::mem::take(b))),
            Kind::Stream(a) => a.poll(cx),
            Kind::Grpc(b, trailers) if b.is_empty() => {
                return Poll::Ready(trailers.take().map(|t| Ok(Frame::trailers(t))));
            }
            Kind::Grpc(b, _) => Poll::Ready(Some(std::mem::take(b))),
        };
        next.map(|b| b.map(|b| Ok(Frame::data(b))))
    }

    /// True for an empty body, which HTTP/2 then sends as headers alone. gRPC
    /// clients need that when an error has no message.
    fn is_end_stream(&self) -> bool {
        matches!(&self.kind, Kind::Full(b) if b.is_empty())
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        match &self.kind {
            Kind::Full(b) => hyper::body::SizeHint::with_exact(b.len() as u64),
            Kind::Stream(_) | Kind::Grpc(..) => hyper::body::SizeHint::default(),
        }
    }
}
