//! The isolates of a workflow piece. Each works on one call at a time, as a
//! process of Node does. A call that does not end takes its isolate with it,
//! and that must not cost another workflow its call.
use super::{Connection, Running, places::Stay};
use crate::{
    CallScope, Code, HttpReply, PieceProcess, Result, Value,
    host::ByteStream,
    link::{Export, Scope},
};
use anyhow::{Context, bail, ensure};
use async_trait::async_trait;
use ph_api::{Events, RequestContext, SubscriptionPlace};
use ph_rt::time::Instant;
use ph_sdk::CancellationToken;
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::OwnedSemaphorePermit;

/// The platform stops the code of an isolate within this time after its call
/// ended, see `GRACE` in `isolate-session.mjs`. A call that was given up must
/// not work beside its next try.
const ENDS: Duration = Duration::from_millis(750);

#[derive(Default)]
struct State {
    /// The isolates without a call. The one that worked last is at the end, and
    /// works next.
    free: Vec<usize>,
    /// When the last call that was given up has stopped.
    ends: Option<Instant>,
}
struct Pool {
    /// As many as pieces can work at once. One starts with its first call.
    slots: Vec<Arc<Running>>,
    state: Mutex<State>,
}
impl Pool {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
#[derive(Clone)]
pub(super) struct Piece(Arc<Pool>);
impl Piece {
    /// `first` can run already.
    pub fn new(first: Running) -> Self {
        let others = (1..super::places::PIECES).map(|slot| first.beside(slot));
        let mut slots: Vec<_> = others.map(Arc::new).collect();
        slots.insert(0, Arc::new(first));
        let state = State {
            free: (0..slots.len()).rev().collect(),
            ends: None,
        };
        Self(Arc::new(Pool {
            slots,
            state: Mutex::new(state),
        }))
    }
    fn first(&self) -> &Running {
        &self.0.slots[0]
    }
    fn closing(&self) -> &CancellationToken {
        &self.first().closing
    }
    async fn take(&self) -> Result<Reserved> {
        tokio::select! {
            reserved = Box::pin(self.wait()) => reserved,
            () = self.closing().cancelled() => bail!("extension has retired"),
        }
    }
    async fn wait(&self) -> Result<Reserved> {
        let turn = self.first().usage.piece().await?;
        let ends = self.0.state().ends;
        if let Some(ends) = ends {
            ph_rt::time::sleep(ends.saturating_duration_since(Instant::now())).await;
        }
        let slot = self.0.state().free.pop();
        // It gives the place back, whatever happens next.
        let mut reserved = Reserved {
            pool: self.0.clone(),
            slot: slot.context("each turn has an isolate")?,
            held: None,
            _turn: turn,
        };
        let running = &self.0.slots[reserved.slot];
        let stay = running.usage.wait(false).await?;
        // It may describe itself with other values, such as a default with the
        // current time. TypeScript accepts that, too.
        let connection = running.connection(async |_| Ok(())).await?;
        reserved.held = Some((connection, stay));
        Ok(reserved)
    }
}

/// An isolate for one call. It goes back if the call was answered, and gets no
/// other call otherwise.
struct Reserved {
    pool: Arc<Pool>,
    slot: usize,
    held: Option<(Arc<Connection>, Stay)>,
    _turn: OwnedSemaphorePermit,
}
impl Drop for Reserved {
    fn drop(&mut self) {
        let running = &self.pool.slots[self.slot];
        let mut state = self.pool.state();
        if let Some((connection, _)) = &self.held
            && !connection.idle()
        {
            running.renew();
            connection.end();
            state.ends = Some(Instant::now() + ENDS);
        }
        state.free.push(self.slot);
    }
}

#[async_trait]
impl Code for Piece {
    fn description(&self) -> &Value {
        &self.first().description
    }
    async fn call(
        &self,
        request: Value,
        mut scope: CallScope<'_>,
        limit: Duration,
    ) -> Result<Value> {
        let process = match scope.process.take() {
            Some(process) => process,
            // Somebody waits for it, for example the editor.
            None => {
                let reserved = ph_rt::time::timeout(super::places::TURN, self.reserve()).await;
                reserved.ok().context(ph_api::Consequence(
                    "other workflow pieces work already, and none ended in time".into(),
                ))??
            }
        };
        let reserved = process.get::<Reserved>();
        let reserved = reserved.context("expected an isolate of this host")?;
        let (connection, _) = reserved.held.as_ref().context("the isolate is gone")?;
        let scope = Scope {
            context: scope.context,
            write: scope.write,
            piece: scope.piece,
            ..Default::default()
        };
        super::Local(self.0.slots[reserved.slot].clone())
            .exchange_with(connection, request, scope, limit)
            .await
    }
    async fn http(
        &self,
        _: Value,
        _: RequestContext,
        _: bool,
        _: Option<ByteStream>,
    ) -> Result<HttpReply> {
        bail!("a workflow piece has no routes")
    }
    async fn subscribe(&self, _: Value, _: RequestContext, _: SubscriptionPlace) -> Result<Events> {
        bail!("a workflow piece has no subscriptions")
    }
    async fn reserve(&self) -> Result<PieceProcess> {
        ensure!(!self.closing().is_cancelled(), "extension has retired");
        Ok(PieceProcess::new(self.take().await?))
    }
    async fn close(&self) -> Result<()> {
        self.closing().cancel();
        for running in &self.0.slots {
            if let Some(connection) = running.live.lock().await.take() {
                connection.end();
            }
        }
        Ok(())
    }
}
