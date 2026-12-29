//! Accept connections up to a limit. A connection that waits for a request
//! costs a file and does no work, so close the longest waiting one when
//! somebody else needs its place. Requests, event streams and WebSockets in
//! progress keep theirs. Streams last for as long as the client likes, so
//! they cannot take the last places. A client that does not take its answer
//! loses its place too.
use super::*;
use axum::body::{Body, HttpBody};
use hyper::{
    body::{Frame, Incoming, SizeHint},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use ph_rt::time::Sleep;
use ph_sdk::CancellationToken;
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::{Arc, Mutex, MutexGuard},
    task::{Context as Poller, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
};
use tower::ServiceExt;

/// A client loses its connection if it takes less than this in the time for it.
/// The system can report free room in steps of more than a megabyte, so a slow
/// client seems to take nothing between two of them.
const LEAST: usize = 250_000;

/// Connections without a request, ordered by when they started to wait.
#[derive(Default)]
struct Waiting {
    next: u64,
    idle: BTreeMap<u64, CancellationToken>,
}
#[derive(Clone, Default)]
struct Queue(Arc<Mutex<Waiting>>);
impl Queue {
    fn lock(&self) -> MutexGuard<'_, Waiting> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn wait(&self, close: &CancellationToken) -> u64 {
        let mut waiting = self.lock();
        waiting.next += 1;
        let ticket = waiting.next;
        waiting.idle.insert(ticket, close.clone());
        ticket
    }
    /// False when the connection was already told to close.
    fn leave(&self, ticket: u64) -> bool {
        self.lock().idle.remove(&ticket).is_some()
    }
    fn close(&self, count: usize) {
        let mut waiting = self.lock();
        for _ in 0..count {
            let Some((_, close)) = waiting.idle.pop_first() else {
                break;
            };
            close.cancel();
        }
    }
    fn len(&self) -> usize {
        self.lock().idle.len()
    }
}

/// One connection's turn. HTTP/1 has one request at a time.
struct Turn {
    queue: Queue,
    close: CancellationToken,
    state: Mutex<State>,
    streams: Arc<Semaphore>,
}
enum State {
    Waiting(u64),
    Busy,
    /// An event stream or a WebSocket.
    Streaming {
        upgraded: bool,
        _place: OwnedSemaphorePermit,
    },
    /// The response is complete, but the socket may not have all of it.
    Sending,
}
impl Turn {
    fn new(queue: &Queue, streams: &Arc<Semaphore>) -> Self {
        let close = CancellationToken::new();
        Self {
            state: Mutex::new(State::Waiting(queue.wait(&close))),
            queue: queue.clone(),
            close,
            streams: streams.clone(),
        }
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// False when the connection was already told to close. The request has
    /// not run then, so the client can safely repeat it.
    fn start(&self) -> bool {
        match std::mem::replace(&mut *self.state(), State::Busy) {
            State::Waiting(ticket) => self.queue.leave(ticket),
            _ => true,
        }
    }
    /// False when streams already take all the places they may have.
    fn stream(&self, upgraded: bool) -> bool {
        let Ok(place) = self.streams.clone().try_acquire_owned() else {
            return false;
        };
        *self.state() = State::Streaming {
            upgraded,
            _place: place,
        };
        true
    }
    fn finish(&self) {
        let mut state = self.state();
        if !matches!(*state, State::Streaming { upgraded: true, .. }) {
            *state = State::Sending;
        }
    }
    fn flushed(&self) {
        let mut state = self.state();
        if matches!(*state, State::Sending) {
            *state = State::Waiting(self.queue.wait(&self.close));
        }
    }
}
impl Drop for Turn {
    fn drop(&mut self) {
        if let State::Waiting(ticket) = *self.state() {
            self.queue.leave(ticket);
        }
    }
}

/// Ends the turn when hyper has taken the whole response.
struct Active(Arc<Turn>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.finish();
    }
}
struct Tracked {
    body: Body,
    _active: Active,
}
impl HttpBody for Tracked {
    type Data = <Body as HttpBody>::Data;
    type Error = axum::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Poller<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// A client that has more of an answer to take than the system keeps for it.
/// Each time that it has to take [`LEAST`] bytes ends when the server has nothing
/// more to send.
struct Blocked {
    end: Pin<Box<Sleep>>,
    taken: usize,
}
impl Blocked {
    fn new(patience: Duration) -> Self {
        Self {
            end: Box::pin(ph_rt::time::sleep(patience)),
            taken: 0,
        }
    }
    /// Ready when the client took too little.
    fn poll(&mut self, patience: Duration, cx: &mut Poller<'_>) -> Poll<()> {
        while self.end.as_mut().poll(cx).is_ready() {
            if self.taken < LEAST {
                return Poll::Ready(());
            }
            *self = Self::new(patience);
        }
        Poll::Pending
    }
}

/// A WebSocket outlives its HTTP connection. Its socket keeps the place.
struct Socket {
    stream: TcpStream,
    /// Only while the client takes less than it gets, so that a usual answer
    /// needs no timer.
    blocked: Option<Blocked>,
    patience: Duration,
    turn: Arc<Turn>,
    _place: OwnedSemaphorePermit,
}
impl Socket {
    fn wrote(
        &mut self,
        written: Poll<io::Result<usize>>,
        cx: &mut Poller<'_>,
    ) -> Poll<io::Result<usize>> {
        match (&written, &mut self.blocked) {
            (Poll::Pending, blocked) => {
                let blocked = blocked.get_or_insert_with(|| Blocked::new(self.patience));
                blocked.poll(self.patience, cx).map(|()| {
                    let error = "the client took too long for the answer";
                    Err(io::Error::new(io::ErrorKind::TimedOut, error))
                })
            }
            (Poll::Ready(Ok(taken)), Some(blocked)) => {
                blocked.taken += taken;
                written
            }
            _ => written,
        }
    }
}
impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Poller<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}
impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Poller<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, bytes);
        self.wrote(written, cx)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Poller<'_>,
        parts: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, parts);
        self.wrote(written, cx)
    }
    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
    /// Hyper flushes the socket after it has written its own buffer.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Poller<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        if matches!(result, Poll::Ready(Ok(()))) {
            self.blocked = None;
            self.turn.flushed();
        }
        result
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Poller<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

pub(super) struct Listener {
    pub listener: TcpListener,
    pub router: Router,
    pub max: usize,
    pub streams: usize,
    pub header: Duration,
    /// How long a client can take for [`LEAST`] bytes of an answer.
    pub patience: Duration,
}
impl Listener {
    /// Serve until `stop`, then let running requests finish.
    pub async fn run(self, stop: CancellationToken) {
        let places = Arc::new(Semaphore::new(self.max));
        let streams = Arc::new(Semaphore::new(self.streams));
        let queue = Queue::default();
        // Every connection holds a sender, so the channel ends with the last.
        let (open, mut closed) = mpsc::channel::<Infallible>(1);
        let accepting = async {
            loop {
                let (stream, address) = match self.listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        refused(&error, &queue).await;
                        continue;
                    }
                };
                // Else a small message waits until the client confirmed the one
                // before, which takes about 40 ms. A failure costs only this.
                let _ = stream.set_nodelay(true);
                let place = place(&places, &queue).await;
                let turn = Arc::new(Turn::new(&queue, &streams));
                let socket = Socket {
                    stream,
                    blocked: None,
                    patience: self.patience,
                    turn: turn.clone(),
                    _place: place,
                };
                let router = self.router.clone();
                let serving = connection(socket, address, router, turn, self.header, stop.clone());
                let open = open.clone();
                ph_rt::spawn(async move {
                    serving.await;
                    drop(open);
                });
            }
        };
        tokio::select! {
            biased;
            _ = stop.cancelled() => {}
            _ = accepting => {}
        }
        queue.close(usize::MAX);
        drop((self.listener, open));
        closed.recv().await;
    }
}
async fn place(places: &Arc<Semaphore>, queue: &Queue) -> OwnedSemaphorePermit {
    loop {
        if let Ok(place) = places.clone().try_acquire_owned() {
            return place;
        }
        queue.close(1);
        // A busy connection can start to wait at any time. Look again.
        let free = places.clone().acquire_owned();
        if let Ok(Ok(place)) = ph_rt::time::timeout(Duration::from_millis(100), free).await {
            return place;
        }
    }
}
async fn refused(error: &io::Error, queue: &Queue) {
    use io::ErrorKind::{ConnectionAborted, ConnectionRefused, ConnectionReset};
    if matches!(
        error.kind(),
        ConnectionAborted | ConnectionRefused | ConnectionReset
    ) {
        return;
    }
    // Usually the process has no files left. Half of the waiting connections
    // make room for this client and for the store.
    tracing::warn!(%error, "cannot accept a connection");
    queue.close(queue.len().div_ceil(2));
    ph_rt::time::sleep(Duration::from_millis(50)).await;
}

async fn answer(
    router: Router,
    turn: Arc<Turn>,
    address: SocketAddr,
    request: hyper::Request<Incoming>,
) -> io::Result<Response> {
    if !turn.start() {
        return Err(io::ErrorKind::ConnectionAborted.into());
    }
    let active = Active(turn);
    let mut request = request.map(Body::new);
    request.extensions_mut().insert(Peer(address.ip()));
    let mut response = router.oneshot(request).await.unwrap_or_else(|e| match e {});
    let upgraded = response.status() == StatusCode::SWITCHING_PROTOCOLS;
    let kind = response.headers().get(header::CONTENT_TYPE);
    let events = kind.is_some_and(|kind| kind.as_bytes().starts_with(b"text/event-stream"));
    if (upgraded || events) && !active.0.stream(upgraded) {
        response = failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "TOO_MANY_STREAMS",
            "The server has no place for another event stream or WebSocket.",
        );
    }
    Ok(response.map(|body| {
        Body::new(Tracked {
            body,
            _active: active,
        })
    }))
}
async fn connection(
    socket: Socket,
    address: SocketAddr,
    router: Router,
    turn: Arc<Turn>,
    header: Duration,
    stop: CancellationToken,
) {
    let service = {
        let turn = turn.clone();
        service_fn(move |request| answer(router.clone(), turn.clone(), address, request))
    };
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(header)
        .serve_connection(TokioIo::new(socket), service)
        .with_upgrades();
    let mut connection = pin!(connection);
    tokio::select! {
        _ = connection.as_mut() => return,
        _ = turn.close.cancelled() => return,
        _ = stop.cancelled() => connection.as_mut().graceful_shutdown(),
    }
    tokio::select! {
        _ = connection => {}
        _ = turn.close.cancelled() => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::timeout,
    };

    const PATIENCE: Duration = Duration::from_millis(400);
    const LONG: Duration = Duration::from_secs(20);

    async fn ask(address: SocketAddr, path: &str) -> io::Result<TcpStream> {
        let mut stream = TcpStream::connect(address).await?;
        let request = format!("GET {path} HTTP/1.1\r\nhost: localhost\r\n\r\n");
        stream.write_all(request.as_bytes()).await?;
        let mut first = [0; 12];
        stream.read_exact(&mut first).await?;
        assert_eq!(&first, b"HTTP/1.1 200");
        Ok(stream)
    }

    #[tokio::test]
    async fn a_client_that_never_reads_loses_its_place() -> io::Result<()> {
        let events = || async {
            let first = futures::stream::iter([Ok::<_, Infallible>("data: 1\n\n")]);
            let body = Body::from_stream(first.chain(futures::stream::pending()));
            ([(header::CONTENT_TYPE, "text/event-stream")], body)
        };
        let router = Router::new()
            .route("/large", get(|| async { vec![b'x'; 32 * 1024 * 1024] }))
            .route("/events", get(events))
            .route("/health", get(|| async { "OK" }));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let listener = Listener {
            listener,
            router,
            max: 3,
            streams: 2,
            header: LONG * 3,
            patience: PATIENCE,
        };
        let stop = CancellationToken::new();
        let server = ph_rt::spawn(listener.run(stop.clone()));

        let mut events = ask(address, "/events").await?;
        let _silent = (ask(address, "/large").await?, ask(address, "/large").await?);
        timeout(LONG, ask(address, "/health")).await??;
        // A stream without events has nothing that its client could take.
        let mut rest = vec![];
        let end = timeout(PATIENCE * 2, events.read_to_end(&mut rest)).await;
        assert!(end.is_err(), "the event stream ended");
        drop(events);

        // Such a client also holds up a stop only for this time.
        let _silent = ask(address, "/large").await?;
        stop.cancel();
        timeout(LONG, server).await??;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_client_has_time_again_after_each_part() {
        const MINUTE: Duration = Duration::from_secs(60);
        let mut blocked = Blocked::new(MINUTE);
        for _ in 0..3 {
            blocked.taken += LEAST;
            let end = timeout(MINUTE, poll_fn(|cx| blocked.poll(MINUTE, cx)));
            assert!(end.await.is_err());
        }
        blocked.taken += LEAST - 1;
        poll_fn(|cx| blocked.poll(MINUTE, cx)).await;
    }
}
