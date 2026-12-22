//! Move a TypeScript server that kept its documents in PostgreSQL. The same
//! script tests the PGlite folders in the `interop` profile.
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;

#[test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
fn the_documents_of_a_typescript_database_move_to_the_same_database() {
    let pg = support::Cluster::start();
    pg.sql("postgres", "CREATE DATABASE team");
    let output = std::process::Command::new("node")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .args(["interop/server-import.mjs", &pg.database("team")])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
