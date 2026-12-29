//! All integration tests of this crate in one program, which links once.

mod analytics;
#[path = "../../ph-analytics/tests/common/mod.rs"]
mod analytics_common;
#[path = "../../ph-store/tests/common/mod.rs"]
mod common;
mod crash;
#[path = "../../ph-store/tests/common/groups.rs"]
mod groups;
#[path = "../../ph-store/tests/common/migration.rs"]
mod migration;
#[path = "../../ph-store/tests/common/places.rs"]
mod places;
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "support/pooler.rs"]
mod pooler;
mod postgres;
mod source;
#[path = "support/standby.rs"]
mod standby;
mod support;
