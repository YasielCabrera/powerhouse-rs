use ph_store::sql::{Backend, Dialect, Migration, Writers};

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
        Migration::new(
            "0007_broken",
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
