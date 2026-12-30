use ph_store::{
    Commit, Store,
    sql::{Backend, Dialect, Migration, PoolMonitor, Writers},
};
use serde_json::json;

/// Inject an invalid follow-up migration after valid DDL. Each adapter runs
/// this against its own isolated database and checks for a complete rollback.
pub struct BrokenUpgrade<'a, B>(pub &'a B);

impl<B: Backend> Backend for BrokenUpgrade<'_, B> {
    type Db = B::Db;
    const DIALECT: Dialect = B::DIALECT;
    const MIGRATIONS: &'static [Migration] = &[
        B::MIGRATIONS[0],
        B::MIGRATIONS[1],
        B::MIGRATIONS[2],
        B::MIGRATIONS[3],
        B::MIGRATIONS[4],
        B::MIGRATIONS[5],
        B::MIGRATIONS[6],
        Migration::new(
            "0008_broken",
            "CREATE TABLE ph_upgrade_probe (id BIGINT);
             INSERT INTO ph_no_such_table(id) VALUES(0);",
        ),
    ];

    fn pool(&self) -> &sqlx::Pool<Self::Db> {
        self.0.pool()
    }
    fn monitor(&self) -> &ph_store::sql::PoolMonitor {
        self.0.monitor()
    }
    fn writers(&self) -> &Writers {
        self.0.writers()
    }
}

/// The program that knows only the first six steps.
#[derive(Clone)]
pub struct Earlier<B>(pub B);
impl<B: Backend> Backend for Earlier<B> {
    type Db = B::Db;
    const DIALECT: Dialect = B::DIALECT;
    const MIGRATIONS: &'static [Migration] = B::MIGRATIONS.split_at(6).0;
    fn pool(&self) -> &sqlx::Pool<Self::Db> {
        self.0.pool()
    }
    fn monitor(&self) -> &PoolMonitor {
        self.0.monitor()
    }
    fn writers(&self) -> &Writers {
        self.0.writers()
    }
}
/// The earlier program writes to a store of the seventh form. The new program
/// then goes on.
pub async fn used_by_both(earlier: &impl Store, store: &impl Store) -> ph_store::Result<()> {
    let head = store.head().await?;
    let mut edit = Commit::default();
    edit.put("earlier", "a", json!(1))
        .append(crate::common::append("earlier", "main", "global", 0));
    assert_eq!(earlier.commit(edit).await?.ordinals, [head + 1]);
    assert_eq!(store.scan("earlier", "", None, 10).await?.len(), 1);
    let mut edit = Commit::default();
    edit.put("earlier", "b", json!(2));
    store.commit(edit).await?;
    assert_eq!(earlier.scan("earlier", "", None, 10).await?.len(), 2);
    Ok(())
}
