//! One subgraph of a package that fails must not take the server down. A model,
//! a processor, a job or a plugin that fails still does, because results
//! would change without it.
use crate::{extensions::PluginServices, package_http::Catalog};
use anyhow::Result;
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
    /// Leave out this subgraph, or stop with an error that names it.
    pub fn leave_out(&self, package: &str, export: &str, error: anyhow::Error) -> Result<()> {
        if self.strict {
            return Err(error.context(format!("subgraph {export} of {package}")));
        }
        let omission = Omission::new(package, export, &error);
        tracing::error!("{omission}");
        self.omitted.add(omission);
        Ok(())
    }
    pub async fn close(&self, graph: &NodeGraph, error: anyhow::Error) -> Result<()> {
        let node = graph.node();
        self.leave_out(node.package().unwrap_or_default(), node.export(), error)?;
        if let Err(error) = graph.close().await {
            tracing::warn!("a subgraph that is left out did not stop: {error:#}");
        }
        Ok(())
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
