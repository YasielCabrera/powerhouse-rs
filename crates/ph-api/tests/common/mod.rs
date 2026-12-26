//! Every test gets its Reactor here. With `PH_TEST_ACCESS_CACHE=8` they all
//! keep the parents and the permissions of so few documents in memory, as a
//! host with little memory does. Each answer must stay the same.
#![allow(dead_code, reason = "each test file uses its own part")]
use anyhow::Result;
use ph_reactor::{Builder, Config, Reactor};
use ph_sdk::Registry;

pub fn config() -> Config {
    let limit = std::env::var("PH_TEST_ACCESS_CACHE").ok();
    Config {
        access_cache: limit.map(|limit| limit.parse().expect("a number of documents")),
        ..Default::default()
    }
}
pub fn builder(registry: Registry) -> Builder {
    Reactor::builder(registry).config(config())
}
pub fn memory(registry: Registry) -> Result<Reactor> {
    builder(registry).build()
}
