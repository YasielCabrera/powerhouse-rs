//! The Rust MCP server is a transport over the authorized Reactor API.
//! Stdio has a fixed local identity. HTTP admits the callers that GraphQL
//! admits and binds each one to just that request.
#[cfg(feature = "native")]
mod actions;
#[cfg(feature = "native")]
mod drives;
mod error;
#[cfg(feature = "native")]
mod schema;
#[cfg(feature = "native")]
mod server;
mod services;
#[cfg(feature = "native")]
mod views;
#[cfg(feature = "native")]
mod workflows;
pub use error::{Code, ToolError};
#[cfg(feature = "native")]
pub use rmcp;
#[cfg(feature = "native")]
pub use server::{INSTRUCTIONS, Tools, router};
#[cfg(feature = "native")]
use server::{not_a_drive, read, refused, target, tool};
pub use services::{Options, RemoteDrives, Remotes, Workflows};
