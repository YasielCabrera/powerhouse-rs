//! Host hooks run in one approved worker throughout startup and shutdown.
//! A plugin is never implicitly re-instantiated after startup side effects.
//!
//! A companion is different. Its processes end while nobody calls them, and
//! each new one replays the start of the server, see [`Replay`].
use crate::{
    Node, NodeGraph, NodeOptions, PackageEntry, RequestContext, Result, Value, json,
    link::Connection,
};
use anyhow::{Context, ensure};
use std::{sync::Arc, time::Duration};

/// The most time of `onShutdown`, and of the end of the process after it.
const FAREWELL: Duration = Duration::from_secs(5);

/// What a process of a plugin does before its first call and after its last.
pub struct Replay {
    /// The hooks of the start in their order, and whether each one can call
    /// the server.
    pub hooks: Vec<(Value, bool)>,
    /// The routes and graphs that the server has published for the plugin.
    pub inventory: Value,
    pub shutdown: Value,
    pub host: ph_api::Host,
    /// Whether the plugin may change documents.
    pub write: bool,
    /// The process stays, because the plugin works without a call.
    pub stays: bool,
}
impl Replay {
    async fn hook(
        &self,
        connection: &Connection,
        data: &Value,
        server: bool,
        limit: Duration,
    ) -> Result<Value> {
        let context = server.then(|| self.host.request(Default::default()));
        let write = self.write && server;
        let call = connection.exchange(data.clone(), context.as_ref(), write, None);
        let called = ph_rt::time::timeout(limit, call).await;
        let name = data["hook"].as_str().or(data["method"].as_str());
        let name = name.unwrap_or_default();
        let answer = called.with_context(|| format!("{name} did not end in time"))?;
        answer.with_context(|| name.to_owned())
    }
    /// Whether the plugin registered the same as before.
    pub(crate) async fn begin(&self, connection: &Connection, limit: Duration) -> Result<bool> {
        for (data, server) in &self.hooks {
            self.hook(connection, data, *server, limit).await?;
        }
        let inventory = json!({"method":"pluginInventory"});
        let now = self.hook(connection, &inventory, false, limit).await?;
        Ok(now == self.inventory)
    }
    /// The process gets no other call after this.
    pub(crate) async fn end(&self, connection: &Connection) -> Result<()> {
        let said = self.hook(connection, &self.shutdown, true, FAREWELL).await;
        connection.close(FAREWELL).await?;
        said.map(|_| ())
    }
}
/// The request for a hook.
fn request(mut data: Value) -> Result<Value> {
    ensure!(data["hook"].is_string(), "invalid plugin hook");
    data["method"] = json!("plugin");
    Ok(data)
}

#[derive(Clone)]
pub struct NodePlugin {
    worker: Node,
    allow_dispatch: bool,
}

pub struct PluginServices {
    pub graphs: Vec<NodeGraph>,
    pub worker: Node,
    pub http: Value,
}

impl NodePlugin {
    pub async fn open(entry: PackageEntry, options: NodeOptions) -> Result<Self> {
        ensure!(entry.kind() == "plugin", "expected a lifecycle plugin");
        let allow_dispatch = entry.options()["allowDispatch"] == true;
        let worker = Node::open(entry, options).await?;
        Ok(Self {
            worker,
            allow_dispatch,
        })
    }
    pub fn description(&self) -> &Value {
        self.worker.description()
    }
    pub async fn hook(&self, data: Value, ctx: Option<&RequestContext>) -> Result<Value> {
        self.worker
            .request(request(data)?, ctx, self.allow_dispatch && ctx.is_some())
            .await
    }
    /// The plugin has done all of this once, and does it again in each new
    /// process.
    pub fn replays(
        &self,
        host: ph_api::Host,
        hooks: Vec<(Value, bool)>,
        shutdown: Value,
        inventory: Value,
        stays: bool,
    ) -> Result<()> {
        let hooks = hooks
            .into_iter()
            .map(|(data, server)| Ok((request(data)?, server)));
        let replay = Replay {
            hooks: hooks.collect::<Result<_>>()?,
            shutdown: request(shutdown)?,
            write: self.allow_dispatch,
            host,
            inventory,
            stays,
        };
        ensure!(
            self.worker.replays(Arc::new(replay)),
            "the plugin has a process of its own already"
        );
        Ok(())
    }
    /// Start the process if none runs.
    pub async fn start(&self) -> Result<()> {
        self.worker.start().await
    }
    /// The routes and graphs that the hooks have registered.
    pub async fn inventory(&self) -> Result<Value> {
        self.worker
            .request(json!({"method":"pluginInventory"}), None, false)
            .await
    }
    /// The services of [`NodePlugin::inventory`].
    pub fn offer(&self, data: &Value) -> Result<PluginServices> {
        let graphs = data["graphs"]
            .as_array()
            .context("missing plugin graphs")?
            .iter()
            .map(|d| NodeGraph::from_description(&self.worker, d, true))
            .collect::<Result<Vec<_>>>()?;
        Ok(PluginServices {
            graphs,
            worker: self.worker.clone(),
            http: data["http"].clone(),
        })
    }
    pub async fn close(&self) -> Result<()> {
        self.worker.close().await
    }
}
