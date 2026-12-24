//! This example is compiled as an independent application by interop/bindings.mjs.
//! The four sibling modules are generated from the local package catalog.
pub mod board;
pub mod drawing;
pub mod quota;
pub mod quota_v1;
use ph_runtime::{Config, Runtime};
use ph_sdk::{Creation, Field};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut config = Config::at("profile");
    config.examples = false;
    config.packages = vec![
        "tracking/powerhouse.json".into(),
        "boards/powerhouse.json".into(),
        "drawings/powerhouse.json".into(),
    ];
    let app = Runtime::open(config.clone()).await?;
    let client = &app.client;
    let account = quota_v1::Handle::create(
        client,
        Creation {
            name: "Team".into(),
            ..Default::default()
        },
    )
    .await?;
    let used = account
        .send(quota_v1::Command::LogMinutes(
            quota_v1::input::LogMinutesInput { minutes: 3.into() },
        ))
        .await?;
    assert_eq!(used.global.minutes, serde_json::Number::from(7));
    let selected = account.send(quota_v1::Command::ToggleQuota).await?;
    assert!(selected.local.visible);
    let upgraded = client.upgrade(account.key(), 2).await?;
    assert_eq!(upgraded.version(), 2);
    assert!(account.state().await.is_err());
    assert!(account.send(quota_v1::Command::ToggleQuota).await.is_err());
    let current = quota::Handle::open(client, account.key()).await?;
    let state = current.state().await?;
    assert_eq!(state.global.minutes, serde_json::Number::from(7));
    assert!(state.local.visible);
    let denied = current
        .dispatch([quota::Command::LogMinutes(quota::input::LogMinutesInput {
            minutes: 9.into(),
        })])
        .await?;
    assert_eq!(
        denied.rejected[0].error_code.as_deref(),
        Some("QUOTA_EXCEEDED")
    );
    assert_eq!(current.state().await?.global.minutes, serde_json::Number::from(7));

    use board::{Command, input, types};
    let plan = board::Handle::create(
        client,
        Creation {
            name: "Launch".into(),
            ..Default::default()
        },
    )
    .await?;
    let item = types::WorkItemInput {
        id: "a".into(),
        title: "Try a Rust package".into(),
        status: None,
        due_at: Field::Missing,
    };
    let changed = plan
        .send(Command::AddItem(input::AddItemInput { item }))
        .await?;
    assert_eq!(changed.global.items[0].status, types::Status::Planned);
    let types::Activity::ItemAdded(activity) = &changed.global.history[0] else {
        anyhow::bail!("unexpected activity")
    };
    assert_eq!(activity.item, "a");
    let select = |id: Field<String>| Command::SelectItem(input::SelectItemInput { id });
    let pinned = plan.send(select(Field::Value("a".into()))).await?;
    assert_eq!(pinned.local.selected.as_deref(), Some("a"));
    let cleared = plan.send(select(Field::Null)).await?;
    assert_eq!(cleared.local.selected, None);
    let sketch = drawing::Handle::create(client, Creation::default()).await?;
    sketch
        .send(drawing::Command::AddCircle(drawing::input::AddCircleInput {
            id: "c1".into(),
            radius: 2.5,
        }))
        .await?;
    app.close().await?;

    let reopened = Runtime::open(config).await?;
    let ready = board::Handle::open(&reopened.client, plan.key()).await?;
    assert_eq!(ready.state().await?.global, cleared.global);
    let account = quota::Handle::open(&reopened.client, current.key()).await?;
    assert!(account.state().await?.local.visible);
    assert_eq!(account.state().await?.global.minutes, serde_json::Number::from(7));
    // The state names the shared interface, and the values are the types that
    // implement it.
    let sketch = drawing::Handle::open(&reopened.client, sketch.key()).await?;
    let shapes = sketch.state().await?.global.shapes;
    let [drawing::types::Shape::Circle(circle), drawing::types::Shape::Group(group)] = &shapes[..]
    else {
        anyhow::bail!("unexpected shapes {shapes:?}")
    };
    assert_eq!((circle.id.as_str(), circle.radius), ("c1", 2.5));
    assert_eq!(group.first, drawing::types::Shape::Circle(circle.clone()));
    // A value without `__typename` has the type that its fields show.
    let plain = sketch
        .send(drawing::Command::AddPlain(drawing::input::AddPlainInput {
            id: "g2".into(),
            radius: Field::Value(4.0),
        }))
        .await?;
    let Some(drawing::types::Shape::Group(group)) = plain.global.shapes.last() else {
        anyhow::bail!("unexpected shapes {:?}", plain.global.shapes)
    };
    let drawing::types::Shape::Circle(circle) = &group.first else {
        anyhow::bail!("unexpected shape {:?}", group.first)
    };
    assert_eq!((circle.id.as_str(), circle.radius), ("g2-circle", 4.0));
    let unclear = drawing::Command::AddUnclear(drawing::input::AddUnclearInput { id: "p".into() });
    let error = sketch.send(unclear).await.err().map(|e| format!("{e:#}"));
    let error = error.unwrap_or_default();
    assert!(error.contains("Circle, Group, Point"), "{error}");
    reopened.close().await?;
    println!(
        "PASS  Typed Rust client against a TypeScript family and a Wasm model, pinned version, domain failure, upgrade, local state, omitted default, null, interface values with and without a type, and restart"
    );
    Ok(())
}
