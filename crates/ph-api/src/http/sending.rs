//! The way of an answer to a client that can be slow, for a host that has
//! little memory and no sockets of its own.
use axum::{
    body::{Body, BodyDataStream, Bytes, HttpBody},
    http::Extensions,
};
use futures::{Stream, StreamExt, stream};
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Poll, ready},
    time::Duration,
};
use tokio::sync::oneshot;

/// The host copies so much at once.
pub const PIECE: usize = 64 * 1024;
/// A client that does not take [`LEAST`] bytes in this time gets no more.
pub(super) const STALLED: Duration = Duration::from_secs(60);
pub(super) const LEAST: usize = 1_000_000;

enum State {
    Open(Box<Sending>),
    /// The client has everything.
    Done,
    /// The client took too little.
    Cut,
}
struct Sending {
    blocks: BodyDataStream,
    /// What the client did not take yet of the last block.
    rest: Bytes,
    /// The bytes that still come, if the body knows it.
    left: Option<u64>,
    taken: usize,
    /// Whether the server gave a block since the last look of the watch.
    fresh: bool,
    /// Whether the client waits for the server, and not the server for it.
    asked: bool,
    _held: Extensions,
}
fn locked(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The body in small pieces, each one when the client asks for it. `held`, with
/// the [`crate::Answer`], and the rest of the body are dropped after the last
/// piece, when the stream is dropped, or when the client takes too long.
pub fn pieces(
    body: Body,
    held: Extensions,
) -> impl Stream<Item = Result<Bytes, axum::Error>> + Send + 'static {
    let state = Arc::new(Mutex::new(State::Open(Box::new(Sending {
        left: body.size_hint().exact(),
        blocks: body.into_data_stream(),
        rest: Bytes::new(),
        taken: 0,
        fresh: false,
        asked: true,
        _held: held,
    }))));
    let (open, end) = oneshot::channel();
    ph_rt::spawn(watch(state.clone(), end));
    stream::poll_fn(move |cx| {
        // Its drop ends the watch.
        let _: &oneshot::Sender<()> = &open;
        let mut state = locked(&state);
        let sending = match &mut *state {
            State::Open(sending) => sending,
            State::Done => return Poll::Ready(None),
            State::Cut => {
                let error = "the client took too long for the answer";
                return Poll::Ready(Some(Err(axum::Error::new(error))));
            }
        };
        sending.asked = true;
        while sending.rest.is_empty() {
            match ready!(sending.blocks.poll_next_unpin(cx)) {
                Some(Ok(block)) => {
                    sending.rest = block;
                    sending.fresh = true;
                }
                end => {
                    *state = State::Done;
                    return Poll::Ready(end);
                }
            }
        }
        let size = sending.rest.len().min(PIECE);
        let piece = sending.rest.split_to(size);
        sending.asked = false;
        sending.taken += size;
        sending.left = sending.left.map(|left| left.saturating_sub(size as u64));
        if sending.left == Some(0) {
            *state = State::Done;
        }
        Poll::Ready(Some(Ok(piece)))
    })
}
async fn watch(state: Arc<Mutex<State>>, mut end: oneshot::Receiver<()>) {
    let mut before = 0;
    while ph_rt::time::timeout(STALLED, &mut end).await.is_err() {
        let mut state = locked(&state);
        let State::Open(sending) = &mut *state else {
            return;
        };
        // The client had less time for a block that just came.
        let fresh = std::mem::take(&mut sending.fresh);
        if !fresh && !sending.asked && sending.taken - before < LEAST {
            *state = State::Cut;
            return;
        }
        before = sending.taken;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Weak;

    /// A body, and whether its host still holds it.
    fn body(
        size: usize,
    ) -> (
        impl Stream<Item = Result<Bytes, axum::Error>> + Unpin,
        Weak<()>,
    ) {
        let mark = Arc::new(());
        let mut held = Extensions::new();
        held.insert(mark.clone());
        let weak = Arc::downgrade(&mark);
        (Box::pin(pieces(vec![7; size].into(), held)), weak)
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_held_until_its_last_piece() {
        let (mut parts, held) = body(PIECE + 1);
        assert_eq!(parts.next().await.unwrap().unwrap().len(), PIECE);
        assert!(held.upgrade().is_some());
        assert_eq!(parts.next().await.unwrap().unwrap().len(), 1);
        assert!(held.upgrade().is_none());
        // Also if the client takes the end much later.
        tokio::time::sleep(STALLED * 3).await;
        assert!(parts.next().await.is_none());
        let (parts, held) = body(PIECE + 1);
        drop(parts);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(held.upgrade().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_takes_little_loses_the_rest() {
        let (mut parts, held) = body(4 * LEAST);
        // Enough for each minute.
        for _ in 0..2 {
            for _ in 0..LEAST.div_ceil(PIECE) {
                parts.next().await.unwrap().unwrap();
            }
            tokio::time::sleep(STALLED).await;
            assert!(held.upgrade().is_some());
        }
        parts.next().await.unwrap().unwrap();
        tokio::time::sleep(STALLED).await;
        assert!(held.upgrade().is_none());
        assert!(parts.next().await.unwrap().is_err());

        // A server that takes long is not the fault of the client.
        let slow = Body::from_stream(stream::once(async {
            tokio::time::sleep(STALLED * 3).await;
            Ok::<_, axum::Error>(Bytes::from_static(b"late"))
        }));
        let mut parts = Box::pin(pieces(slow, Extensions::new()));
        assert_eq!(parts.next().await.unwrap().unwrap(), "late");
        assert!(parts.next().await.is_none());
    }
}
