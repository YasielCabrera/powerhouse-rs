//! Runtime-composed GraphQL schemas for Reactor and application subgraphs.
/// Snapshot of the public schema served by the reference Reactor subgraph.
pub const REACTOR_SDL: &str = include_str!("../schema/reactor.graphql");
pub const INSPECTION_SDL: &str = concat!(
    "scalar JSONObject\n",
    include_str!("../schema/inspection.graphql"),
    include_str!("../schema/failed-transfers.graphql"),
    include_str!("../schema/crashes.graphql")
);
/// The move of a drive between the objects of a server.
pub const OBJECTS_SDL: &str = include_str!("../schema/objects.graphql");
/// Repairs of a sync channel. TypeScript offers them only to its own process.
pub const SYNC_ADMIN_SDL: &str = include_str!("../schema/sync-admin.graphql");
/// The accepted credentials of a server that keeps them in its store. TypeScript
/// has no such server.
pub const IDENTITY_ADMIN_SDL: &str = concat!(
    "scalar JSONObject\n",
    include_str!("../schema/identity-admin.graphql")
);
/// The second part is only for a Rust server.
pub const INSPECTION_ADMIN_SDL: &str = concat!(
    "scalar JSONObject\n",
    include_str!("../schema/inspection-admin.graphql"),
    include_str!("../schema/maintenance.graphql")
);
pub const PACKAGES_SDL: &str = include_str!("../schema/packages.graphql");

mod access;
mod administration;
mod arguments;
mod behind;
mod clients;
mod codes;
mod direct;
mod discovery;
mod drives;
mod engine;
mod extend;
pub mod gate;
mod headers;
mod http;
mod info;
mod limits;
mod models;
mod objects;
pub use objects::{HOME, MOST_OBJECTS, Moving, OBJECT_UNAVAILABLE, Peers, Visit};
mod omitted;
mod pace;
mod paths;
mod reactor;
mod scalars;
mod shared;
mod text;
mod trust;
mod unconfirmed;
mod unions;
mod variables;
mod weight;
pub use access::{
    Change, Copy, Host, Identity, Notice, OwnerClaim, PackageService, RequestContext, Right,
    edit_stored_permissions, guard_stored_permissions,
};
pub use administration::{AuthGraph, SystemGraph};
pub use anyhow::Result;
pub use async_graphql::{Request, Response};
pub use async_trait::async_trait;
pub use behind::{Behind, Lagging, Looking};
pub use drives::{DriveGraph, is_drive};
pub use engine::{
    Api, ApiBuilder, Consequence, Events, FailedJob, FieldRequest, GraphChange, Kept, Parent,
    Refusal, STORE_MOVED, STORE_UNAVAILABLE, Subgraph, WRITE_UNCONFIRMED, WeakApi, not_writable,
    store_unavailable, undecided,
};
pub use headers::Headers;
pub use http::large::{Bodies, Large, Moves, StoredBody};
pub use http::room::{Answer, Full, MOST_ANSWER, Place, Room, Ticket};
pub use http::sending;
#[cfg(feature = "native")]
pub use http::server::{Server, Waiting, serve, serve_metrics, serve_router, serve_with};
pub use http::{
    Peer, Turn, authorization, failure, health, later, moved, router, rpc_failure, socket,
    too_slow, unchecked, within_limit,
};
pub use info::{Ended, Operation, OperationKind};
pub use limits::{Limits, Platform, SubscriptionPlace};
pub use models::ModelGraph;
pub use omitted::{Omission, Omitted};
pub use ph_sdk as sdk;
pub use reactor::ReactorGraph;
pub use scalars::Scalars;
pub use serde_json::{Value, json};
pub use shared::shared_types;
pub use text::{parse_query, parse_schema};
pub use trust::{ANY, Address, Trust};
pub use unconfirmed::{Unconfirmed, unconfirmed};
