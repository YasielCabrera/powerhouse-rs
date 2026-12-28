//! One subgraph of a package that fails must not take the server down. A model,
//! a processor, a job or a plugin that fails still does, because results
//! would change without it.
//!
//! This is different on a host without processes. Its operator cannot start the
//! server with another file, so one package must never stop it. There a failed
//! processor or job sets all code of its package aside.
use crate::{extensions::PluginServices, package_http::Catalog};
use anyhow::{Result, anyhow};
use ph_api::{Omission, Omitted};
use ph_extensions::{Node, NodeGraph};
use ph_packages::Extension;

/// The name of a part of a package in an error.
pub(crate) fn part(package: &str, extension: &Extension) -> String {
    format!("{} {} of {package}", extension.kind, extension.export)
}

#[derive(Clone)]
pub(crate) struct Failures {
    strict: bool,
    omitted: Omitted,
}
impl Failures {
    pub fn new(strict: bool, omitted: Omitted) -> Self {
        Self { strict, omitted }
    }
    /// Every failure is an error, as during the installation of a package.
    pub fn strict(&self) -> Self {
        Self::new(true, self.omitted.clone())
    }
    /// No failure is an error, because the server runs already.
    pub fn running(&self) -> Self {
        Self::new(false, self.omitted.clone())
    }
    fn record(&self, omission: Omission) {
        tracing::error!("{omission}");
        self.omitted.add(omission);
    }
    /// Leave out this subgraph or these scalars, or stop with an error that
    /// names them.
    pub fn leave_out(
        &self,
        package: &str,
        (kind, export): (&str, &str),
        error: anyhow::Error,
    ) -> Result<()> {
        if self.strict {
            return Err(error.context(format!("{kind} {export} of {package}")));
        }
        self.record(Omission::export(package, kind, export, &error));
        Ok(())
    }
    /// This server has nothing that could start the export.
    pub fn unsupported(&self, package: &str, kind: &str, export: &str) -> Result<()> {
        let error = match kind {
            "piece" => anyhow!(
                "a piece needs the workflow runtime. That needs an administrator, a policy other than OPEN, and workflowDocuments or workflowRuntime"
            ),
            "plugin" => anyhow!(
                "a plugin needs a process of Node. In a Worker, extensions.companion gives it one, if the package comes with the deployment"
            ),
            _ => anyhow!("a {kind} needs a process of Node, which this server does not have"),
        };
        if self.strict {
            return Err(error.context(format!("{kind} {export} of {package}")));
        }
        self.record(Omission::export(package, kind, export, &error));
        Ok(())
    }
    /// Run without the code of this package.
    pub fn set_aside(&self, package: &str, error: anyhow::Error) -> Result<()> {
        if self.strict {
            return Err(error.context(format!("the code of {package}")));
        }
        self.record(Omission::code(package, &error));
        Ok(())
    }
    /// Leave out this subgraph, which can still fit later.
    pub fn refuse(&self, graph: &NodeGraph, error: anyhow::Error) -> Result<()> {
        let node = graph.node();
        let part = (node.kind(), node.export());
        self.leave_out(node.package().unwrap_or_default(), part, error)
    }
    pub async fn close(&self, graph: &NodeGraph, error: anyhow::Error) -> Result<()> {
        self.refuse(graph, error)?;
        if let Err(error) = graph.close().await {
            tracing::warn!("a subgraph that is left out did not stop: {error:#}");
        }
        Ok(())
    }
    /// The plugins whose HTTP routes fit to the server and to the plugins before
    /// them.
    pub fn plugins(
        &self,
        nodes: &[Node],
        plugins: Vec<PluginServices>,
        max_body: usize,
    ) -> Result<Vec<PluginServices>> {
        let mut fit = vec![];
        for plugin in plugins {
            fit.push(plugin);
            let Err(error) = Catalog::with_plugins(nodes, &[], &fit, max_body) else {
                continue;
            };
            if let Some(PluginServices { worker, .. }) = fit.pop() {
                let (package, export) = (worker.package().unwrap_or_default(), worker.export());
                if self.strict {
                    return Err(error.context(format!("plugin {export} of {package}")));
                }
                self.record(Omission::export(package, "plugin", export, &error));
            }
        }
        Ok(fit)
    }
    /// The subgraphs whose HTTP routes fit to the others, and all routes.
    pub async fn routes(
        &self,
        nodes: &[Node],
        graphs: Vec<NodeGraph>,
        plugins: &[PluginServices],
        max_body: usize,
    ) -> Result<(Vec<NodeGraph>, Catalog)> {
        let mut catalog = Catalog::with_plugins(nodes, &[], plugins, max_body)?;
        let mut fit = vec![];
        for graph in graphs {
            fit.push(graph);
            match Catalog::with_plugins(nodes, &fit, plugins, max_body) {
                Ok(next) => catalog = next,
                Err(error) => {
                    if let Some(graph) = fit.pop() {
                        self.close(&graph, error).await?;
                    }
                }
            }
        }
        Ok((fit, catalog))
    }
}
