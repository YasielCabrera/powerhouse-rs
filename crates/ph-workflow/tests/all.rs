//! All integration tests of this crate in one program, which links once.

mod access;
mod activepieces;
mod catalog;
mod documents;
mod loops;
mod network;
mod passes;
mod pieces;
#[allow(dead_code)]
#[path = "../../ph-extensions/tests/support/mod.rs"]
mod places;
mod polling;
mod run_history;
mod runs;
mod secrets;
#[allow(dead_code)]
mod support;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
mod webhooks;
