//! All integration tests of this crate in one program, which links once.

mod http;
mod lists;
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod outages;
mod rights;
mod schemas;
#[cfg(feature = "native")]
mod stdio;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
