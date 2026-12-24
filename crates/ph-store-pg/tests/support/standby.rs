use super::support::{Cluster, command, run};
use anyhow::Result;
use ph_reactor::{Action, Admission, Creation, JobStatus, Plan, Reactor, Subject};
use ph_signing::Identity;
use ph_store::{Store, sql::Backend};
use ph_store_pg::PgStore;
use serde_json::json;
use sqlx::PgPool;
use std::{
    fs::{self, OpenOptions},
    io::Write,
    sync::Arc,
    time::Duration,
};

impl Cluster {
    fn standby(&self) -> Result<Self> {
        let source = self.directory.path();
        let directory = Self::private_dir()?;
        let db = directory.path().join("db");
        let mut backup = command("pg_basebackup");
        if cfg!(windows) {
            // Both servers have the same accounts.
            fs::copy(source.join("password"), directory.path().join("password"))?;
            backup.env("PGPASSWORD", self.password());
            backup.args(["--host", "127.0.0.1"]);
        } else {
            backup.arg("--host").arg(source);
        }
        run(backup
            .args([
                "--port",
                &self.port(),
                "--username",
                "ph_store_test",
                "--write-recovery-conf",
                "--wal-method=stream",
                "--checkpoint=fast",
                "--pgdata",
            ])
            .arg(&db));
        writeln!(
            OpenOptions::new()
                .append(true)
                .open(db.join("postgresql.auto.conf"))?,
            "\n{}",
            Self::address(directory.path())
        )?;
        run(command("pg_ctl")
            .arg("-D")
            .arg(&db)
            .arg("-l")
            .arg(directory.path().join("postgres.log"))
            .args(["-w", "start"]));
        Ok(Self { directory })
    }
    async fn take_over(&self, primary: &Cluster, store: &PgStore) -> Result<()> {
        let checkpoint: String = sqlx::query_scalar("SELECT pg_current_wal_flush_lsn()::text")
            .fetch_one(store.pool())
            .await?;
        let pool = PgPool::connect(&self.url()).await?;
        tokio::time::timeout(Duration::from_secs(15),async {
            loop {
                let replayed: bool= sqlx::query_scalar("SELECT pg_is_in_recovery() AND COALESCE(pg_last_wal_replay_lsn() >= $1::text::pg_lsn, false)")
                    .bind(&checkpoint).fetch_one(&pool).await?;
                if replayed { return Ok::<_,sqlx::Error>(()) }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await??;
        // Fence the old writer before promotion. Each server has its own address.
        run(command("pg_ctl")
            .arg("-D")
            .arg(primary.directory.path().join("db"))
            .args(["-m", "immediate", "-w", "stop"]));
        run(command("pg_ctl")
            .arg("-D")
            .arg(self.directory.path().join("db"))
            .args(["-w", "promote"]));
        assert!(
            !sqlx::query_scalar::<_, bool>("SELECT pg_is_in_recovery()")
                .fetch_one(&pool)
                .await?
        );
        pool.close().await;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs PostgreSQL server tools including pg_basebackup. Uses two private clusters"]
async fn postgres_replica_promotion() -> Result<()> {
    let primary = Cluster::start();
    let url = primary.url();
    let store = PgStore::connect(&url).await?;
    let identity = Identity::ephemeral();
    let build = |db: PgStore| {
        Reactor::builder(ph_examples::registry()?)
            .identity(identity.clone())
            .store(Arc::new(db))
            .build()
    };
    let a = build(store.clone())?;
    let b = build(PgStore::connect(&url).await?)?;
    let key = a
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?
        .key();
    let private = b
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?
        .key();
    let standby = primary.standby()?;
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..12 {
        let r = if n % 2 == 0 { a.clone() } else { b.clone() };
        let k = key.clone();
        tasks.spawn(async move {
            r.execute(
                &k,
                vec![Action::new(
                    "ADD_TASK",
                    json!({"id":n.to_string(),"title":"promote"}),
                )],
            )
            .await?
            .ensure_applied()
        });
    }
    while let Some(done) = tasks.join_next().await {
        done??;
    }
    let mut late = Action::new("SET_GOAL", json!({"goal":"late"}));
    late.timestamp_utc_ms = "2021-01-01T00:00:01.000Z".into();
    let mut early = Action::new("SET_GOAL", json!({"goal":"early"}));
    early.timestamp_utc_ms = "2021-01-01T00:00:00.000Z".into();
    a.execute(&key, vec![late.clone()])
        .await?
        .ensure_applied()?;
    b.execute(&key, vec![early]).await?.ensure_applied()?;
    assert_eq!(
        a.local().require(&key).await?.state["global"]["goal"],
        "late"
    );
    a.execute(
        &key,
        vec![Action::new("RETRACT", json!({"target":late.id}))],
    )
    .await?
    .ensure_applied()?;
    let expected = a.local().require(&key).await?;
    assert_eq!(expected.state["global"]["goal"], "early");
    assert_eq!(
        expected.state["global"]["tasks"].as_array().unwrap().len(),
        12
    );
    let grant = json!({"id":"r","description":"","effect":"allow","capability":{"can":"read"},"principal":{"anyone":true}});
    b.execute(
        &private,
        vec![Action::scoped(
            "auth",
            "INITIALIZE_AUTH",
            json!({"version":1,"grants":[grant]}),
        )],
    )
    .await?
    .ensure_applied()?;
    assert!(a.view(Subject::default()).get(&private).await?.is_some());
    a.pause_projections();
    let revoke = a
        .submit(
            &private,
            vec![Action::scoped("auth", "REMOVE_GRANT", json!({"id":"r"}))],
        )
        .await?;
    let token = revoke.written().await?.consistency_token;
    assert!(b.view(Subject::default()).get(&private).await?.is_none());
    let one = Plan {
        key: "one".into(),
        document_id_or_slug: key.document_id.clone(),
        scope: "global".into(),
        branch: None,
        actions: vec![Action::new(
            "ADD_TASK",
            json!({"id":"carried","title":"survive"}),
        )],
        depends_on: vec![],
    };
    let two = Plan {
        key: "two".into(),
        depends_on: vec!["one".into()],
        actions: vec![Action::new("SET_GOAL", json!({"goal":"done"}))],
        ..one.clone()
    };
    let pending = a.accept_batch(vec![two, one], Admission::Local).await?;
    let snapshot = store.export().await?;
    standby.take_over(&primary, &store).await?;
    let next = PgStore::connect(&standby.url()).await?;
    assert_eq!(next.export().await?, snapshot);
    let r = build(next)?;
    assert!(!r.consistent(&token).await?);
    assert!(r.view(Subject::default()).get(&private).await?.is_none());
    assert_eq!(r.local().require(&key).await?, expected);
    r.recover().await?;
    assert!(r.consistent(&token).await?);
    assert!(r.view(Subject::default()).get(&private).await?.is_none());
    for (_, j) in pending.jobs {
        assert_eq!(
            r.handle(&j.id).await?.readable().await?.status,
            JobStatus::ReadReady
        );
    }
    let after = r.local().require(&key).await?;
    assert_eq!(after.state["global"]["goal"], "done");
    assert_eq!(after.state["global"]["tasks"].as_array().unwrap().len(), 13);
    assert_eq!(r.rebuild(&key).await?, after);
    assert_eq!(r.recover().await?, 0);
    Ok(())
}
