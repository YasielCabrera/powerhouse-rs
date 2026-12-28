//! PGlite persistence for one fenced worker per browser namespace.
pub use ph_store::journal::{
    Contents, Delta, Journal, JournalStore as BrowserStore, Loaded, VERSION,
};
#[cfg(target_arch = "wasm32")]
mod bridge;
#[cfg(target_arch = "wasm32")]
pub use bridge::PGlite;
