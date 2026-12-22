use anyhow::Result;
use ph_runtime::drives::ResolveDrive;
use ph_runtime::{Config, DriveDeclaration, Runtime};
use ph_sdk::{Action, DocumentKey, Propagation};
use serde_json::json;

#[tokio::test]
async fn both_drive_families_seed_once_and_respect_deletion_intent() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let mut cfg = Config::at(root);
    cfg.project_root = Some(root.into());
    std::fs::write(root.join("logo.png"), [1, 2, 3])?;
    cfg.drives = serde_json::from_value(json!([
        {"slug":"projects","name":"Projects","preferredEditor":"editor","icon":"logo.png"},
        {"slug":"docs","documentType":"powerhouse/reactor-drive","availableOffline":false,"sharingType":"private"}
    ]))?;
    let r = Runtime::open(cfg.clone()).await?;
    assert_eq!(r.drives.created, ["projects", "docs"]);
    let projects = r
        .client
        .read()
        .require(&DocumentKey::main("projects"))
        .await?;
    let docs = r.client.read().require(&DocumentKey::main("docs")).await?;
    assert_eq!(
        projects.header.document_type,
        ph_system_models::document_drive::ID
    );
    assert_eq!(projects.header.meta["preferredEditor"], "editor");
    assert_eq!(
        projects.state["global"]["icon"],
        "data:image/png;base64,AQID"
    );
    assert_eq!(projects.state["local"]["availableOffline"], true);
    assert_eq!(projects.state["local"]["sharingType"], "public");
    assert_eq!(docs.state["local"]["sharingType"], "private");
    assert_eq!(docs.state["local"]["availableOffline"], false);
    assert_eq!(docs.header.document_type, ph_system_models::DRIVE);
    r.client
        .apply(
            &projects.key(),
            Action::new("SET_DRIVE_NAME", json!({"name":"Real user change"})),
        )
        .await?;
    let count = r.store().head().await?;
    r.close().await?;
    cfg.drives[0].name = Some("A new default".into());
    let s = Runtime::open(cfg.clone()).await?;
    assert_eq!(s.drives.existing, ["projects", "docs"]);
    assert_eq!(s.store().head().await?, count);
    assert_eq!(
        s.client.read().require(&projects.key()).await?.state["global"]["name"],
        "Real user change"
    );
    s.client
        .delete_with_options(&projects.key(), Propagation::Orphan, true)
        .await?;
    s.client.delete(&docs.key(), Propagation::Orphan).await?;
    s.close().await?;
    cfg.rebuild = true;
    let t = Runtime::open(cfg).await?;
    assert_eq!(t.drives.created, ["docs"]);
    assert_eq!(t.drives.reserved, ["projects"]);
    assert_ne!(t.drives.ids["docs"], docs.header.id);
    assert_eq!(
        t.reactor().resolve(&DocumentKey::main("projects")).await?,
        projects.key()
    );
    assert!(
        t.client
            .read()
            .get(&DocumentKey::main("projects"))
            .await?
            .is_none()
    );
    t.close().await
}

#[test]
fn validate_drive_declarations_before_writing() -> Result<()> {
    let mut cfg = Config::in_memory();
    cfg.drives = vec![DriveDeclaration::new("repeated"); 2];
    assert!(cfg.resolve_drives().is_err());
    for bad in [
        json!({"slug":"a/b"}),
        json!({"slug":"x","documentType":"foo"}),
        json!({"slug":"x","remote":{"url":"https://example.com/graphql/r"}}),
    ] {
        cfg.drives = serde_json::from_value(json!([bad]))?;
        assert!(cfg.resolve_drives().is_err());
    }
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("app");
    std::fs::create_dir(&root)?;
    std::fs::write(dir.path().join("secret.png"), "unrelated")?;
    let mut drive = DriveDeclaration::new("a");
    drive.icon = Some("../secret.png".into());
    assert!(drive.resolve(&root).is_err());
    Ok(())
}
