//! What an operator reads when a database does not open.
#[allow(dead_code, reason = "the other tests use the rest")]
mod support;
use ph_store::Store;
use ph_store_pg::{PoolLimits, Source};
use std::time::Duration;
use support::Cluster;

fn limits() -> PoolLimits {
    PoolLimits {
        // Windows needs about two seconds to refuse a connection.
        acquire_timeout: Duration::from_millis(if cfg!(windows) { 5000 } else { 500 }),
        ..Default::default()
    }
}
/// Both ways to use the URL fail. Return the message without its secrets.
async fn failure(url: &str) -> String {
    let source = Source::parse(url).unwrap();
    let opened = source.open(limits()).await.err().unwrap().to_string();
    for secret in ["stranger", "hunter2", "://"] {
        assert!(!opened.contains(secret), "{opened}");
    }
    assert!(opened.contains(source.place()), "{opened}");
    opened
}

#[tokio::test]
async fn a_refused_connection_names_the_address() {
    // A port that nothing uses now.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let url = format!("postgres://stranger:hunter2@{address}/app");
    let error = failure(&url).await;
    assert!(
        error.contains(&format!("the database app on {address}")),
        "{error}"
    );
    assert!(error.contains("connection was refused"), "{error}");
    let checked = Source::parse(&url).unwrap().is_typescript(limits()).await;
    let checked = checked.unwrap_err().to_string();
    assert!(checked.contains("connection was refused"), "{checked}");
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_failed_login_database_and_migration_differ() {
    let pg = Cluster::start();
    let (login, rest) = pg
        .url()
        .split_once('@')
        .map(|(a, b)| (a.to_owned(), b.to_owned()))
        .unwrap();
    let stranger = failure(&format!("postgres://stranger:hunter2@{rest}")).await;
    assert!(stranger.contains("refused the login"), "{stranger}");
    assert!(stranger.contains("SQLSTATE 28"), "{stranger}");

    let missing = failure(&pg.database("nothere")).await;
    assert!(missing.contains("the database nothere on"), "{missing}");
    assert!(
        missing.contains("does not exist (SQLSTATE 3D000)"),
        "{missing}"
    );

    pg.sql("postgres", "CREATE DATABASE taken");
    pg.sql("taken", "CREATE VIEW ph_store_kv AS SELECT 1");
    let migration = failure(&pg.database("taken")).await;
    assert!(
        migration.contains("migration of its tables failed"),
        "{migration}"
    );
    assert!(migration.contains("SQLSTATE 42P07"), "{migration}");
    for error in [stranger, missing, migration] {
        assert!(!error.contains(&login), "{error}");
        assert!(!error.contains("connection was refused"), "{error}");
    }
    let source = Source::parse(&pg.url()).unwrap();
    for _ in 0..2 {
        let empty = source.schema(limits()).await.unwrap();
        assert_eq!((empty.version, empty.pending[0]), (0, "0001_store"));
    }
    let store = source.open(limits()).await;
    assert_eq!(store.unwrap().head().await.unwrap(), 0);
    pg.sql("postgres", "UPDATE ph_store_clock SET version=3");
    let earlier = source.schema(limits()).await.unwrap();
    assert_eq!(earlier.version, 3);
    assert_eq!(earlier.pending, ["0004_analytics_rows"]);
}
