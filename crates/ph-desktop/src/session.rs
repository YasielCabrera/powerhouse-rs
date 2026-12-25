use crate::catalog::Catalog;
use crate::egui;
use crate::workspace::{Command, Snapshot, Workspace};
use anyhow::{Context, Result};
use ph_runtime::SyncReport;
use ph_sdk::{CancellationToken, Event};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, mpsc},
    time::Duration,
};
use tokio::{
    sync::{broadcast, mpsc as channel},
    task::{JoinHandle, JoinSet},
};
#[derive(Clone)]
pub struct ModelInfo {
    pub id: String,
    pub name: String,
    pub version: u32,
    /// The end of a file name, without a dot. It can be empty.
    pub extension: String,
    pub specification: Value,
}
#[derive(Clone)]
pub struct Commands(channel::UnboundedSender<Command>);
impl Commands {
    pub fn send(&self, cmd: Command) -> bool {
        self.0.send(cmd).is_ok()
    }
}
pub enum Update {
    Account(ph_sdk::Client),
    Snapshot(Arc<Snapshot>),
    Saved,
    Error(String),
    Syncing,
    Synced { channel: String, report: SyncReport },
    SyncError { channel: String, error: String },
    Closed,
}
struct ReturnPath {
    context: egui::Context,
    target: mpsc::Sender<Update>,
}
impl ReturnPath {
    fn send(&self, msg: Update) {
        let _ = self.target.send(msg);
        self.context.request_repaint();
    }
}
/// Window-side handles. Drain updates each frame. Schedule slow reads
/// on the background executor instead of blocking the native event loop.
pub struct Session {
    #[cfg(feature = "embedded")]
    pub graphql: crate::GraphClient,
    pub client: ph_sdk::Client,
    pub executor: tokio::runtime::Handle,
    pub packages: ph_runtime::Packages,
    pub commands: Commands,
    pub updates: mpsc::Receiver<Update>,
    pub models: BTreeMap<String, ModelInfo>,
    pub did: String,
    pub initial: Arc<Snapshot>,
}
pub(crate) fn models(w: &Workspace) -> BTreeMap<String, ModelInfo> {
    w.runtime
        .reactor()
        .registry()
        .iter()
        .map(|model| {
            let about = &model.definition()["model"];
            let name = about["name"].as_str().unwrap_or(model.id());
            (
                model.id().into(),
                ModelInfo {
                    id: model.id().into(),
                    name: name.into(),
                    version: model.version(),
                    extension: about["extension"].as_str().unwrap_or_default().into(),
                    specification: model.specification().clone(),
                },
            )
        })
        .collect()
}
/// What a window starts with.
pub(crate) struct Start {
    /// Received since before the read of the catalog.
    events: broadcast::Receiver<Event>,
    catalog: Catalog,
    initial: Snapshot,
}
impl Start {
    pub fn look(&self) -> crate::theme::Look {
        self.initial.prefs.look
    }
    pub async fn read(ws: &Workspace) -> Result<Self> {
        let events = ws.runtime.reactor().subscribe();
        let catalog = ws.catalog().await?;
        let initial = ws.show(&catalog).await?;
        Ok(Self {
            events,
            catalog,
            initial,
        })
    }
}
pub(crate) fn launch(
    rt: &tokio::runtime::Runtime,
    ws: Workspace,
    start: Start,
    context: egui::Context,
) -> (Session, JoinHandle<Result<()>>) {
    let (sender, receive) = channel::unbounded_channel();
    let (target, updates) = mpsc::channel();
    let session = Session {
        #[cfg(feature = "embedded")]
        graphql: ws.graphql(),
        client: ws.runtime.client.clone(),
        executor: rt.handle().clone(),
        packages: ws.runtime.manager.packages(),
        commands: Commands(sender),
        updates,
        models: models(&ws),
        did: ws.runtime.key.did().into(),
        initial: Arc::new(start.initial),
    };
    let job = rt.spawn(actor(
        ws,
        start.catalog,
        start.events,
        receive,
        ReturnPath { context, target },
    ));
    (session, job)
}

type Network = JoinSet<(String, Result<SyncReport>)>;
/// What the window knows about each channel. A window without input draws no
/// frame, so an exchange that brings nothing new must not send an update.
#[derive(Default)]
struct Known {
    channels: BTreeMap<String, Result<[usize; 5], String>>,
    announced: bool,
}
impl Known {
    fn held(&self, channel: &str) -> usize {
        let last = self.channels.get(channel);
        last.and_then(|result| result.as_ref().ok())
            .map_or(0, |shown| shown[0])
    }
    fn learn(&mut self, channel: &str, result: Result<SyncReport, String>) -> Option<Update> {
        let shown = result.as_ref().map_err(String::clone).map(|report| {
            let files = &report.attachments;
            [
                report.held,
                report.received,
                report.pushed,
                files.pending,
                files.failed,
            ]
        });
        let old = self.channels.insert(channel.into(), shown.clone());
        if !self.announced && old == Some(shown) {
            return None;
        }
        let channel = channel.to_owned();
        Some(match result {
            Ok(report) => Update::Synced { channel, report },
            Err(error) => Update::SyncError { channel, error },
        })
    }
}
fn replicate(ws: &Workspace, tasks: &mut Network, known: &mut Known, ui: &ReturnPath, asked: bool) {
    if ws.prefs.offline || ws.prefs.peers.is_empty() {
        return;
    }
    if !tasks.is_empty() {
        // The person wants to see the exchange that already runs.
        if asked && !known.announced {
            known.announced = true;
            ui.send(Update::Syncing);
        }
        return;
    }
    let peers = &ws.prefs.peers;
    known
        .channels
        .retain(|id, _| peers.iter().any(|peer| peer.id == *id));
    known.announced = asked || known.channels.len() < peers.len();
    if known.announced {
        ui.send(Update::Syncing);
    }
    for peer in peers {
        let session = peer.session(&ws.runtime, &ws.sync, Some(&ws.attachments));
        let id = peer.id.clone();
        tasks.spawn(async move {
            let result = async { session?.sync(Duration::from_secs(60)).await }.await;
            (id, result)
        });
    }
}
async fn actor(
    mut ws: Workspace,
    mut catalog: Catalog,
    mut events: broadcast::Receiver<Event>,
    mut commands: channel::UnboundedReceiver<Command>,
    ui: ReturnPath,
) -> Result<()> {
    let lost: CancellationToken = ws.runtime.lost();
    let mut network = Network::default();
    let mut known = Known::default();
    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let mut changed = true;
        tokio::select! {
            _=lost.cancelled()=>{ui.send(Update::Closed);break},
            cmd=commands.recv()=>{
                let Some(cmd)=cmd else{break};
                if matches!(cmd,Command::Close){break}
                if matches!(cmd,Command::Sync){replicate(&ws,&mut network,&mut known,&ui,true);continue}
                if matches!(cmd,Command::EditorRead(..)){ws.apply(cmd).await?;continue}
                let account=matches!(cmd,Command::Account(_));
                let reconnect=account||matches!(cmd,Command::Connect(_)|Command::Disconnect(_)|Command::Offline(_));
                let edited=!matches!(cmd,Command::Refresh|Command::Location{..}|Command::Select(_)|Command::Look(_));
                if reconnect{network.shutdown().await;known=Known::default();}
                if account||matches!(cmd,Command::Refresh){catalog.forget();}
                let result=ws.apply(cmd).await;
                if account{ui.send(Update::Account(ws.runtime.client.clone()));}
                match result {
                    Ok(())=>{
                        if edited{ui.send(Update::Saved);}
                        if reconnect{replicate(&ws,&mut network,&mut known,&ui,true);}
                    },
                    Err(error)=>ui.send(Update::Error(format!("{error:#}")))
                }
            },
            _=interval.tick()=>{replicate(&ws,&mut network,&mut known,&ui,false);continue;},
            event=events.recv()=>{
                if matches!(event,Ok(Event::Job{..})){continue}
                catalog.note(event.ok());
            },
            Some(event)=network.join_next(),if !network.is_empty()=>{
                let (channel,result)=event.context("network worker")?;
                let held=known.held(&channel);
                changed=result.as_ref().is_ok_and(|r|r.applied>0||r.held!=held||r.attachments.downloaded>0);
                if let Some(update)=known.learn(&channel,result.map_err(|e|e.to_string())){ui.send(update);}
            }
        }
        if changed {
            // Coalesce multiple job and projection notifications. The view,
            // never a broadcast payload, is the source of the next frame.
            catalog.receive(&mut events);
            let snapshot = async {
                catalog.refresh(&ws.runtime.client.read()).await?;
                ws.show(&catalog).await
            };
            match snapshot.await {
                Ok(snapshot) => ui.send(Update::Snapshot(Arc::new(snapshot))),
                Err(error) => ui.send(Update::Error(error.to_string())),
            }
        }
    }
    network.shutdown().await;
    ws.close().await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(pushed: usize, polls: usize) -> Result<SyncReport, String> {
        let operations = serde_json::json!({
            "polls": polls, "renegotiations": 0, "received": 0, "applied": 0,
            "rejected": 0, "duplicates": 0, "pushed": pushed, "processed": 0,
            "acknowledged": 0, "pending": 0, "held": 0, "deadLetters": 0,
        });
        Ok(SyncReport {
            operations: serde_json::from_value(operations).unwrap(),
            attachments: Default::default(),
        })
    }

    /// Each update makes the window draw a frame.
    #[test]
    fn an_exchange_that_brings_nothing_new_sends_no_update() {
        let mut known = Known::default();
        let failed = || Err("no connection".to_owned());
        assert!(known.learn("a", report(0, 1)).is_some());
        assert!(known.learn("a", report(0, 2)).is_none());
        assert!(known.learn("b", report(0, 1)).is_some());
        assert!(known.learn("a", report(1, 1)).is_some());
        assert!(known.learn("a", failed()).is_some());
        assert!(known.learn("a", failed()).is_none());
        // The window already shows that an exchange runs, so it needs its end.
        known.announced = true;
        assert!(known.learn("a", failed()).is_some());
    }
}
