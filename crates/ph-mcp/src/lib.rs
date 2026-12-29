//! The Rust MCP server is a transport over the authorized Reactor API.
//! Stdio has a fixed local identity. HTTP admits the callers that GraphQL
//! admits and binds each one to just that request. The library `rmcp` gives the
//! types of the messages. Its server needs the runtime of Tokio, which a Worker
//! does not have.
mod actions;
mod catalog;
mod drives;
mod error;
mod http;
mod jsonpath;
mod messages;
mod schema;
mod server;
mod services;
#[cfg(feature = "native")]
mod stdio;
mod views;
mod workflows;
pub use error::{Code, ToolError};
pub use http::router;
pub use messages::INSTRUCTIONS;
pub use server::Tools;
use server::{missing, not_a_drive, read, refused, target};
pub use services::{Options, RemoteDrives, Remotes, Workflows};
