//! A native Switchboard can be embedded in a Rust application or started
//! with the bundled binary. Use the same runtime for server and desktop.

/// The name of the server in its log, which operators can filter by.
const LOG: &str = "ph_switchboard";

pub mod archive;
mod background;
mod config;
pub mod dotenv;
mod exports;
mod failures;
mod fleet;
mod inspection;
mod late;
pub mod maintenance;
mod memory;
pub use memory::Memory;
mod metrics;
mod moves;
pub mod moving;
mod objects;
mod package_http;
mod packages;
mod pieces;
mod place;
pub mod plugins;
mod provision;
mod remotes;
mod renown;
mod reports;
#[cfg(feature = "native")]
mod requests;
mod segments;
#[cfg(feature = "native")]
mod server;
mod services;
mod stopping;
mod uploads;
#[cfg_attr(not(feature = "native"), allow(dead_code))]
mod workflows;
#[cfg(feature = "native")]
pub use config::Options;
pub use config::{
    Access, AccessControl, AccessMode, Approvals, Attachments, Config, ConfigFile, Connect,
    Missing, PACKAGES_FOLDER, ServerConfig, WorkerSettings, project_catalog,
};
pub use metrics::Totals;
pub use objects::{Folders, Objects};
pub use package_http::Scope;
pub use packages::starts_live;
pub use ph_ai as ai;
pub use ph_analytics as analytics;
pub use ph_api::{self as api, Api, Host, ModelGraph, Subgraph};
pub use ph_connect::{Page, Published};
pub use ph_extensions::{self as extensions, Processor, Task};
pub use ph_mcp as mcp;
pub use ph_privacy as privacy;
pub use ph_runtime::{self as runtime, Runtime};
#[cfg(feature = "native")]
pub use ph_runtime::{shutdown_signal, unless_stopped};
pub use ph_sdk as sdk;
pub use ph_secrets as secrets;
pub use ph_workflow as workflow;
pub use place::{Databases, Parts, SERVER_KEYS, Site, Variables};
pub use provision::{ExtensionLimits, Extensions};
pub use reports::{Number, Reports, Route};
#[cfg(feature = "native")]
pub use server::{App, Builder, Switchboard, log};
pub use services::{Embedded, Services};
