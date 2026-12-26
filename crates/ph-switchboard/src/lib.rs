//! A native Switchboard can be embedded in a Rust application or started
//! with the bundled binary. Use the same runtime for server and desktop.

/// The name of the server in its log, which operators can filter by.
const LOG: &str = "ph_switchboard";

mod background;
mod config;
pub mod dotenv;
mod exports;
mod failures;
mod inspection;
mod metrics;
mod package_http;
mod packages;
pub mod plugins;
mod provision;
mod remotes;
mod renown;
mod server;
mod services;
mod workflows;
pub use config::{
    Access, AccessControl, AccessMode, Approvals, Attachments, Config, ConfigFile, Connect,
    Options, PACKAGES_FOLDER, ServerConfig, project_catalog,
};
pub use package_http::Scope;
pub use packages::starts_live;
pub use ph_ai as ai;
pub use ph_analytics as analytics;
pub use ph_api::{self as api, Api, Host, ModelGraph, Subgraph};
pub use ph_extensions::{self as extensions, Processor, Task};
pub use ph_mcp as mcp;
pub use ph_privacy as privacy;
pub use ph_runtime::{self as runtime, Runtime, shutdown_signal, unless_stopped};
pub use ph_sdk as sdk;
pub use ph_secrets as secrets;
pub use ph_workflow as workflow;
pub use provision::ExtensionLimits;
pub use server::{App, Builder, Switchboard, log};
pub use services::{Embedded, Services};
