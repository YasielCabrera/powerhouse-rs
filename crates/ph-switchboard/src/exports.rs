//! Start the exports of packages: subgraphs, processors and jobs.
use crate::{failures, provision::Provision};
use anyhow::{Context, Result, bail};
use futures::{StreamExt, TryStreamExt};
use ph_api::Host;
use ph_extensions::{NodeGraph, NodeProcessor, NodeTask};
use ph_packages::VerifiedPackage;
use std::{sync::Arc, time::Duration};

/// More packages that load at once only slow each other down.
const PACKAGES: usize = 4;

pub(crate) enum Export {
    /// A server can run without a subgraph that does not load.
    Graph(String, Result<NodeGraph>),
    /// With the time for one operation.
    Processor(Box<NodeProcessor>, Duration),
    Job(NodeTask),
}

/// Start one export after the other, because the setup of one can need what
/// another one has prepared.
pub(crate) async fn start(
    provision: &Provision,
    host: &Host,
    package: &Arc<VerifiedPackage>,
) -> Result<Vec<Export>> {
    provision.check_analytics(package);
    let runs = |kind: &str| matches!(kind, "subgraph" | "processor" | "job" | "piece" | "plugin");
    if !provision.runs_code() {
        if package.extensions.iter().any(|e| runs(&e.kind)) {
            tracing::warn!(
                "this server cannot run the code of packages, so {} has only its models here",
                package.name
            );
        }
        return Ok(vec![]);
    }
    let mut started = vec![];
    for (index, extension) in package.extensions.iter().enumerate() {
        let (entry, options) = provision.entry(package, index)?;
        let part = failures::part(&package.name, extension);
        started.push(match entry.kind() {
            "subgraph" => {
                let graph = NodeGraph::open_with(entry, options, Some(host.clone())).await;
                Export::Graph(extension.export.clone(), graph)
            }
            "processor" => {
                let timeout = options.timeout;
                let processor = async {
                    NodeProcessor::open_with(entry, options, Some(host.clone()))
                        .await?
                        .with_host(host.clone())
                        .await
                };
                Export::Processor(Box::new(processor.await.context(part)?), timeout)
            }
            "job" => {
                let job = NodeTask::open(entry, options).await.context(part)?;
                let job = job.following(host.reactor.growth());
                Export::Job(job.kept_in(host.reactor.store().clone()))
            }
            // The browser, the command line, the workflows and the host of
            // the plugins start these.
            "editor" | "app" | "function" | "piece" | "plugin" => continue,
            kind => bail!("unsupported extension {kind} in {}", package.name),
        });
    }
    Ok(started)
}

/// Start several packages at once. The answer has their order, because it
/// decides a conflict.
pub(crate) async fn start_all(
    provision: &Provision,
    host: &Host,
    packages: Vec<Arc<VerifiedPackage>>,
) -> Result<Vec<(Arc<VerifiedPackage>, Vec<Export>)>> {
    futures::stream::iter(packages)
        .map(|package| {
            Box::pin(async move {
                let started = start(provision, host, &package).await?;
                Ok((package, started))
            })
        })
        .buffered(PACKAGES)
        .try_collect()
        .await
}
