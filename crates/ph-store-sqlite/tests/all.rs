//! All integration tests of this crate in one program, which links once.

#[path = "../../ph-store/tests/common/mod.rs"]
mod common;
mod explore;
#[path = "../../ph-store/tests/common/groups.rs"]
mod groups;
#[path = "../../ph-store/tests/common/migration.rs"]
mod migration;
#[path = "../../ph-store/tests/common/places.rs"]
mod places;
mod process;
mod sqlite;
