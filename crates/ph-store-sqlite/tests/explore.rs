//! The pages of a table, for a person who looks for a mistake.
use ph_store_sqlite::{
    SqliteStore,
    explore::{CUT, Clause, Explorer, Selection, Table, Test},
};
use std::path::PathBuf;

const ROWS: u64 = 100_000;

async fn store(folder: &tempfile::TempDir, insert: &'static str) -> PathBuf {
    let path = folder.path().join("a store's #1.sqlite3");
    let store = SqliteStore::open(&path).await.unwrap();
    use ph_store::sql::Backend;
    sqlx::raw_sql(insert).execute(store.pool()).await.unwrap();
    store.close().await;
    path
}
async fn table(explorer: &mut Explorer, name: &str) -> Table {
    let mut tables = explorer.tables().await.unwrap().into_iter();
    tables.find(|table| table.name == name).unwrap()
}
fn clause(column: &str, test: Test, value: &str) -> Clause {
    Clause {
        column: column.into(),
        test,
        value: value.into(),
        or: false,
    }
}

#[tokio::test]
async fn a_table_of_100_000_rows_opens_one_page_at_a_time() {
    let folder = tempfile::tempdir().unwrap();
    let insert = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100000)
        INSERT INTO ph_store_events SELECT i,'d'||(i%10),'main','global',i,'op'||i,
        '{\"i\":'||i||'}',NULL FROM n";
    let path = store(&folder, insert).await;
    let mut explorer = Explorer::open(&path).await.unwrap();
    let events = table(&mut explorer, "ph_store_events").await;
    let mut all = Selection {
        sort: Some(("ordinal".into(), true)),
        ..Default::default()
    };
    assert_eq!(explorer.count(&events, &all).await.unwrap(), ROWS);
    let page = explorer.rows(&events, &all, 0, 25).await.unwrap();
    assert_eq!(page.len(), 25);
    assert_eq!(page[0][0].as_deref(), Some("100000"));
    assert_eq!(page[24][0].as_deref(), Some("99976"));
    let page = explorer.rows(&events, &all, ROWS - 10, 25).await.unwrap();
    assert_eq!(page.len(), 10);
    assert_eq!(page[9][0].as_deref(), Some("1"));
    // A number is compared as a number, and AND binds more than OR.
    all.clauses = vec![
        clause("ordinal", Test::LessOrEqual, "9"),
        clause("document_id", Test::Equal, "d3"),
        Clause {
            or: true,
            ..clause("operation_id", Test::Like, "OP9999_")
        },
    ];
    assert_eq!(explorer.count(&events, &all).await.unwrap(), 11);
    all.clauses = vec![clause("source_peer", Test::NotNull, "")];
    assert_eq!(explorer.count(&events, &all).await.unwrap(), 0);
    // It stops at the limit and does not read the rest.
    all.clauses.clear();
    let error = explorer.csv(&events, &all, 1 << 20).await.unwrap_err();
    assert!(error.to_string().contains("more than 1 MB"), "{error}");
    let page = explorer.rows(&events, &all, 0, 1).await.unwrap();
    assert_eq!(page.len(), 1);
}

#[tokio::test]
async fn a_page_cuts_a_large_value_and_a_copy_does_not() {
    let folder = tempfile::tempdir().unwrap();
    let insert = "INSERT INTO ph_store_kv VALUES
        ('job','a',1,replace(hex(zeroblob(50000)),'00','é')),
        ('job','b',2,NULL),
        ('job','c',3,'say \"hi\", \"you\"')";
    let path = store(&folder, insert).await;
    let mut explorer = Explorer::open(&path).await.unwrap();
    let records = table(&mut explorer, "ph_store_kv").await;
    let names: Vec<_> = records.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["namespace", "entry_key", "revision", "payload"]);
    let jobs = Selection {
        clauses: vec![clause("namespace", Test::Equal, "job")],
        sort: Some(("entry_key".into(), false)),
    };
    let page = explorer.rows(&records, &jobs, 0, 25).await.unwrap();
    let cut = page[0][3].as_deref().unwrap();
    assert_eq!(cut.chars().count(), CUT + 1);
    assert!(cut.ends_with("é…"));
    assert_eq!(page[1][3], None);
    let row = explorer.row(&records, &page[0]).await.unwrap().unwrap();
    assert_eq!(row.chars().count(), "job,a,1,".len() + 50_000);
    let all = explorer.csv(&records, &jobs, 1 << 20).await.unwrap();
    let lines: Vec<_> = all.lines().collect();
    assert_eq!(lines[0], "namespace,entry_key,revision,payload");
    assert_eq!(lines[1], row);
    assert_eq!(lines[2], "job,b,2,NULL");
    assert_eq!(lines[3], "job,c,3,\"say \"\"hi\"\", \"\"you\"\"\"");
}

#[tokio::test]
async fn a_search_ends_when_nobody_waits_for_it() {
    let folder = tempfile::tempdir().unwrap();
    // It has rows without an end.
    let view = "CREATE VIEW endless AS WITH RECURSIVE n(i) AS \
        (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT i FROM n";
    let path = store(&folder, view).await;
    let mut explorer = Explorer::open(&path).await.unwrap();
    let endless = Table {
        name: "endless".into(),
        columns: vec![],
    };
    let all = Selection::default();
    let short = std::time::Duration::from_millis(200);
    let count = tokio::time::timeout(short, explorer.count(&endless, &all)).await;
    assert!(count.is_err());
    let long = std::time::Duration::from_secs(60);
    let tables = tokio::time::timeout(long, explorer.tables()).await;
    assert!(!tables.unwrap().unwrap().is_empty());
    explorer.close().await.unwrap();
}

#[tokio::test]
async fn it_only_reads_and_knows_the_names_of_the_schema() {
    let folder = tempfile::tempdir().unwrap();
    let missing = folder.path().join("no.sqlite3");
    assert!(Explorer::open(&missing).await.is_err());
    assert!(!missing.exists());
    let path = store(&folder, "INSERT INTO ph_store_purges VALUES('x')").await;
    let mut explorer = Explorer::open(&path).await.unwrap();
    let mut purges = table(&mut explorer, "ph_store_purges").await;
    let one = Selection::default();
    let page = explorer.rows(&purges, &one, 0, 25).await.unwrap();
    // The Reactor writes while the page is open.
    let open = SqliteStore::open(&path).await.unwrap();
    {
        use ph_store::sql::Backend;
        let delete = sqlx::raw_sql("DELETE FROM ph_store_purges");
        delete.execute(open.pool()).await.unwrap();
    }
    assert_eq!(explorer.row(&purges, &page[0]).await.unwrap(), None);
    assert_eq!(explorer.count(&purges, &one).await.unwrap(), 0);
    let other = Selection {
        clauses: vec![clause("1=1; --", Test::Null, "")],
        sort: None,
    };
    let error = explorer.rows(&purges, &other, 0, 25).await.unwrap_err();
    assert!(error.to_string().contains("has no column"), "{error}");
    purges.name = "ph_store_purges\"; DROP TABLE ph_store_kv; --".into();
    assert!(explorer.rows(&purges, &one, 0, 25).await.is_err());
    explorer.close().await.unwrap();
}
