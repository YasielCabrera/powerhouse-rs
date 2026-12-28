//! Start the exports of packages: subgraphs, processors and jobs.
use crate::{failures, provision::Provision};
use anyhow::{Context, Result, bail};
use futures::{StreamExt, TryStreamExt};
use ph_api::Host;
use ph_extensions::{NodeGraph, NodeProcessor, NodeTask, isolate::StartsLater};
use ph_packages::{Extension, VerifiedPackage};
use ph_workflow::Piece;
use std::{sync::Arc, time::Duration};

/// More packages that load at once only slow each other down.
const PACKAGES: usize = 4;

pub(crate) enum Export {
    /// A server can run without a subgraph that does not load.
    Graph(Extension, Result<NodeGraph>),
    /// With the time for one operation.
    Processor(Box<NodeProcessor>, Duration),
    Job(NodeTask),
    /// Only a host without processes starts it here.
    Piece(Box<Piece>),
    /// The kind and the name of an export that this server has nothing for.
    Unsupported(String, String),
}

/// What became of the code of a package.
pub(crate) enum Started {
    Runs(Vec<Export>),
    /// The host cannot run code before the server has started.
    Later,
    Fails(anyhow::Error),
}

/// Start one export after the other, because the setup of one can need what
/// another one has prepared.
pub(crate) async fn start(
    provision: &Provision,
    host: &Host,
    package: &Arc<VerifiedPackage>,
) -> Result<Vec<Export>> {
    provision.check_analytics(package);
    let runs = |kind: &str| {
        let kinds = ["subgraph", "scalars", "processor", "job", "piece", "plugin"];
        kinds.contains(&kind)
    };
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
            "subgraph" | "scalars" => {
                let graph = NodeGraph::open_with(entry, options, Some(host.clone())).await;
                if let Err(error) = &graph
                    && error.is::<StartsLater>()
                {
                    return graph.map(|_| vec![]);
                }
                Export::Graph(extension.clone(), graph)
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
            "piece" if provision.hosted() && provision.pieces.is_some() => {
                let pieces = provision.pieces.as_ref().context("no workflow runtime")?;
                let piece = pieces.open(entry, options).await.context(part)?;
                Export::Piece(Box::new(piece))
            }
            "plugin" if provision.plugins.contains(&package.name) => continue,
            "piece" | "plugin" if provision.hosted() => {
                Export::Unsupported(extension.kind.clone(), extension.export.clone())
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
/// decides a conflict. On a computer, a package that fails is an error.
pub(crate) async fn start_all(
    provision: &Provision,
    host: &Host,
    packages: Vec<Arc<VerifiedPackage>>,
) -> Result<Vec<(Arc<VerifiedPackage>, Started)>> {
    futures::stream::iter(packages)
        .map(|package| {
            Box::pin(async move {
                let started = match start(provision, host, &package).await {
                    Ok(exports) => Started::Runs(exports),
                    Err(error) if error.is::<StartsLater>() => Started::Later,
                    Err(error) if provision.hosted() => Started::Fails(error),
                    Err(error) => return Err(error),
                };
                Ok((package, started))
            })
        })
        .buffered(PACKAGES)
        .try_collect()
        .await
}
