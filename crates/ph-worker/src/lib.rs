//! A Switchboard inside one Cloudflare Durable Object.
//!
//! `js/worker.mjs` has the Worker in front and the class of the object. Each
//! object has its own instance of this module, and in it one [`Server`]: the
//! store in the database of the object, and the same services and routes as the
//! native server. docs/worker.md tells how to run it.

#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
mod alarm;
#[cfg(target_arch = "wasm32")]
mod bodies;
#[cfg(target_arch = "wasm32")]
mod exchange;
#[cfg(target_arch = "wasm32")]
mod files;
#[cfg(target_arch = "wasm32")]
mod kept;
#[cfg(target_arch = "wasm32")]
mod log;
#[cfg(target_arch = "wasm32")]
mod models;
#[cfg(target_arch = "wasm32")]
mod objects;
#[cfg(target_arch = "wasm32")]
mod packages;
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
mod rest;
#[cfg(target_arch = "wasm32")]
mod restore;
#[cfg(target_arch = "wasm32")]
mod server;
#[cfg(target_arch = "wasm32")]
mod sockets;
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
mod work;

#[cfg(target_arch = "wasm32")]
pub use restore::Restore;
#[cfg(target_arch = "wasm32")]
pub use server::Server;
