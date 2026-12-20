//! A Powerhouse peer for exploring interop, deliberately limited to
//! main-branch v3 documents with one global model version.
#[cfg(feature = "embedded")]
mod embedded;
mod model;
mod replica;
pub mod signing;
mod store;
mod sync;
mod wire;

pub use model::Model;
pub use replica::Replica;
pub use store::Store;
pub use sync::{Exchange, Peer};
pub use wire::{Action, Operation, operation_id, state_hash};
