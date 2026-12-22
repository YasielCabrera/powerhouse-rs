//! An immutable, independently deployable Connect application for axum.
//! Only packaged public assets can be served. Browser navigation shares the
//! origin with GraphQL and drive discovery through content negotiation.
mod archive;
mod catalog;
pub use catalog::{CATALOG, Catalog};
mod http;
mod shell;
pub use archive::{Bundle, Inventory, pack};
pub use http::mount;
pub use shell::{Shell, ShellInfo};
