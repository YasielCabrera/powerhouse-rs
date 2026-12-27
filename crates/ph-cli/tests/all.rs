//! All integration tests of this crate in one program, which links once.

mod apps;
mod bins;
#[allow(dead_code)]
#[path = "../build.rs"]
mod build;
mod bundle;
mod cloud;
mod commands;
mod containers;
mod dev_watch;
mod install;
mod installed;
mod online;
mod package_add;
mod package_shapes;
mod publish;
mod registry;
mod replica;
mod sdk;
mod server_import;
mod settings;
mod sign_in;
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
