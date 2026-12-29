//! All integration tests of this crate in one program, which links once.

mod accounts;
mod acting;
mod administration;
mod answers;
mod arguments;
mod common;
mod composition;
mod connections;
mod damaged;
mod drive_link;
mod drives;
mod generated;
mod graph;
mod holding;
mod large;
mod licensed;
mod members;
mod news;
mod objects;
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod outages;
mod permissions;
mod polls;
mod query_limits;
mod readiness;
mod room;
mod scalars;
mod shared;
mod sockets;
mod streams;
mod turns;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
