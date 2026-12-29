//! All integration tests of this crate in one program, which links once.

mod ai;
mod anonymous;
mod attachments;
mod changes;
#[path = "support/cloud.rs"]
mod cloud;
#[cfg(unix)]
mod crash;
mod drives;
mod error_reports;
#[path = "../../ph-processors/tests/common/every.rs"]
mod every;
mod fleet;
#[path = "support/group.rs"]
mod group;
mod http;
mod identity_store;
mod idle;
mod inspection;
mod limits;
mod local_access;
mod mcp;
mod metrics;
mod moved;
mod moves;
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod package_access;
mod package_analytics;
mod package_approvals;
mod package_contract;
mod package_database;
mod package_environment;
mod package_errors;
mod package_failures;
mod package_headers;
mod package_limits;
mod package_logs;
mod package_network;
mod package_outages;
mod package_plugin;
mod package_processes;
mod package_subscriptions;
mod package_types;
mod package_updates;
mod parts;
mod peer_failures;
mod platform;
mod plugins;
#[path = "support/probe.rs"]
mod probe;
mod protected;
#[path = "../../ph-runtime/tests/common/records.rs"]
mod records;
mod relational;
mod resources;
mod restart;
mod rotation;
mod server;
mod settings;
mod sign_in_outages;
#[path = "support/socket.rs"]
mod socket;
mod start;
mod startup;
mod startup_postgres;
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
mod sync_admin;
mod telemetry;
mod tokens;
mod trust;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
mod workflow_documents;
mod workflow_pieces;
mod workflow_runtime;
