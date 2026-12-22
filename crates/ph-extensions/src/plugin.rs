//! Host hooks run in one approved worker throughout startup and shutdown.
//! A plugin is never implicitly re-instantiated after startup side effects.
use crate::{Node, NodeGraph, NodeOptions, PackageEntry, RequestContext, Result, Value, json};
use anyhow::{Context, ensure};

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
    pub async fn hook(&self, mut data: Value, ctx: Option<&RequestContext>) -> Result<Value> {
        ensure!(data["hook"].is_string(), "invalid plugin hook");
        data["method"] = json!("plugin");
        self.worker
            .request(data, ctx, self.allow_dispatch && ctx.is_some())
            .await
    }
    pub async fn services(&self) -> Result<PluginServices> {
        let data = self
            .worker
            .request(json!({"method":"pluginInventory"}), None, false)
            .await?;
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
