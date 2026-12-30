//! All integration tests of this crate in one program, which links once.

mod ahead;
mod at_once;
mod check;
mod crashes;
mod decided;
mod distant;
mod erasures;
mod error_names;
mod group_rules;
mod groups;
mod growth;
mod held;
#[path = "../../ph-store/tests/common/host.rs"]
mod host;
mod idle;
mod imports;
mod keyframes;
mod last_change;
mod late;
mod links;
mod moves;
mod one_look;
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod pages;
mod parents;
mod protocol;
mod reactor;
mod receipts;
mod recent;
mod recovery;
mod refused;
mod repeated;
mod retries;
mod scheduler;
mod signatures;
mod slugs;
mod states;
mod targets;
mod unanswered;
mod unnamed;
mod upgrades;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
mod workflow_models;
