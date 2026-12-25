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
    sync::mpsc as channel,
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
pub(crate) fn launch(
    rt: &tokio::runtime::Runtime,
    ws: Workspace,
    initial: Snapshot,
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
        initial: Arc::new(initial),
    };
    let job = rt.spawn(actor(ws, receive, ReturnPath { context, target }));
    (session, job)
}

type Network = JoinSet<(String, Result<SyncReport>)>;
fn replicate(ws: &Workspace, tasks: &mut Network, ui: &ReturnPath) {
    if ws.prefs.offline || ws.prefs.peers.is_empty() || !tasks.is_empty() {
        return;
    }
    ui.send(Update::Syncing);
    for peer in &ws.prefs.peers {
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
    mut commands: channel::UnboundedReceiver<Command>,
    ui: ReturnPath,
) -> Result<()> {
    let lost: CancellationToken = ws.runtime.lost();
    let mut events = ws.runtime.reactor().subscribe();
    let mut network = Network::default();
    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let mut changed = true;
        tokio::select! {
            _=lost.cancelled()=>{ui.send(Update::Closed);break},
            cmd=commands.recv()=>{
                let Some(cmd)=cmd else{break};
                if matches!(cmd,Command::Close){break}
                if matches!(cmd,Command::Sync){replicate(&ws,&mut network,&ui);continue}
                if matches!(cmd,Command::EditorRead(..)){ws.apply(cmd).await?;continue}
                let account=matches!(cmd,Command::Account(_));
                let reconnect=account||matches!(cmd,Command::Connect(_)|Command::Disconnect(_)|Command::Offline(_));
                let edited=!matches!(cmd,Command::Refresh|Command::Location{..}|Command::Select(_)|Command::Look(_));
                if reconnect{network.shutdown().await;}
                let result=ws.apply(cmd).await;
                if account{ui.send(Update::Account(ws.runtime.client.clone()));}
                match result {
                    Ok(())=>{
                        if edited{ui.send(Update::Saved);}
                        if reconnect{replicate(&ws,&mut network,&ui);}
                    },
                    Err(error)=>ui.send(Update::Error(format!("{error:#}")))
                }
            },
            _=interval.tick()=>{replicate(&ws,&mut network,&ui);continue;},
            event=events.recv()=>{
                if matches!(event,Ok(Event::Job{..})){continue}
            },
            Some(event)=network.join_next(),if !network.is_empty()=>match event.context("network worker")?{
                (channel,Ok(report))=>{changed=report.applied>0||report.held>0||report.attachments.downloaded>0;ui.send(Update::Synced{channel,report})},
                (channel,Err(e))=>{ui.send(Update::SyncError{channel,error:e.to_string()});changed=false;}
            }
        }
        if changed {
            // Coalesce multiple job and projection notifications. The view,
            // never a broadcast payload, is the source of the next frame.
            while events.try_recv().is_ok() {}
            match ws.snapshot().await {
                Ok(snapshot) => ui.send(Update::Snapshot(Arc::new(snapshot))),
                Err(error) => ui.send(Update::Error(error.to_string())),
            }
        }
    }
    network.shutdown().await;
    ws.close().await
}
