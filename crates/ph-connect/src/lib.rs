//! An immutable, independently deployable Connect application for axum.
//! Only packaged public assets can be served. Browser navigation shares the
//! origin with GraphQL and drive discovery through content negotiation.
#[cfg(feature = "bundle")]
mod archive;
mod catalog;
pub use catalog::{CATALOG, Catalog};
#[cfg(feature = "bundle")]
mod http;
#[cfg(feature = "bundle")]
mod policy;
mod published;
#[cfg(feature = "bundle")]
mod reload;
mod settings;
#[cfg(feature = "bundle")]
mod shell;
#[cfg(feature = "bundle")]
pub use archive::{Bundle, base_path, pack};
#[cfg(feature = "bundle")]
pub use http::mount;
#[cfg(feature = "bundle")]
pub use policy::protect;
pub use published::{Inventory, Page, Published};
#[cfg(feature = "bundle")]
pub use reload::Live;
pub use settings::merge;
#[cfg(feature = "bundle")]
pub use shell::{Shell, ShellInfo};
