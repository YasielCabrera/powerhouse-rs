//! Trusted host services. Processors consume the durable log. Resolvers
//! get a request-scoped public client and never receive the store.
pub use ph_processors::{
    Arrival, CancellationToken, Checkpoint, Commit, Delivery, DrivePlace, Duties, Handover,
    Installation, Load, Priority, Processor, Projection, ProjectionRecord, Result, Runner,
    Settings, Succession, Task, Value, async_trait, inspect_processors, json,
};
mod supervisor;
pub use supervisor::{Background, Monitor, Passes, Supervisor, TaskStatus};
mod access;
mod calls;
mod clients;
#[cfg(feature = "companion")]
pub mod companion;
#[cfg(feature = "native")]
mod database;
mod entry;
mod factory;
mod guest;
mod host;
pub mod isolate;
mod link;
mod network;
#[cfg(feature = "native")]
mod node;
#[cfg(test)]
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod plugin;
pub use plugin::{NodePlugin, PluginServices, Replay};
mod subgraph;
#[cfg(test)]
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
pub use calls::{Listeners, Services};
#[cfg(feature = "native")]
pub use database::{Database, Modules, Storage};
pub use entry::{PackageEntry, Tables};
pub use host::{
    ByteStream, CallScope, Code, Crowded, Ended, HttpReply, Node, PackageHost, PieceCall,
    PieceHost, PieceProcess, execute_package, invoke,
};
pub use network::Hosts;
#[cfg(feature = "native")]
pub use node::SharedProcess;
use ph_api::RequestContext;
pub use ph_model_js::{Crashed, NodeOptions, Output};
pub use subgraph::{NodeGraph, NodeProcessor, NodeTask};

/// The future of a function on the path from a package to the store. A caller
/// that holds such a future itself needs stack for it, several times in a build
/// without optimization, and a thread has only 2 MiB.
type Boxed<'a, T> = futures::future::BoxFuture<'a, Result<T>>;
