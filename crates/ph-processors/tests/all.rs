//! All integration tests of this crate in one program, which links once.

mod drives;
#[path = "common/every.rs"]
mod every;
mod idle;
mod independent;
mod leases;
mod moves;
mod projection;
mod revisions;
mod upgrade;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
