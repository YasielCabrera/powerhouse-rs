use anyhow::Result;
use ph_analytics::{
    Analytics, Calendar, Conversion, Filter, Function, Granularity, Operator, Parameters,
    Selection, Series, combine, multi_currency, query,
};
use ph_api::{ApiBuilder, Host, Identity};
use ph_identity::{Authorization, AuthorizationPolicy, Credentials};
use ph_processors::Runner;
use ph_sdk::{Action, Client, Reactor};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::sync::Arc;

fn sample(start: &str, n: f64) -> Series {
    Series::single("plan/1", start, "Budget", n)
        .unit("DAI")
        .dimension("team", "dev/backend")
}
fn filter() -> Filter {
    Filter {
        start: Some("2024-02-28".into()),
        end: Some("2024-03-02".into()),
        metrics: vec!["Budget".into()],
        granularity: Granularity::Daily,
        dimensions: vec![Selection::new("team", "dev", 1)],
        ..Default::default()
    }
}

#[test]
fn partial_vest_leap_day_and_half_open_boundaries() -> Result<()> {
    let mut vest = sample("2024-02-26", 40.);
    vest.function = Function::DssVest;
    vest.end = Some("2024-03-01".into());
    vest.params = Some(Parameters {
        cliff: Some("2024-02-29".into()),
    });
    let points = vec![
        vest,
        sample("2024-02-27", 3.),
        sample("2024-02-29", 7.),
        sample("2024-03-02", 10.),
    ];
    let periods = query(&points, &filter(), Calendar::Powerhouse)?;
    assert_eq!(
        periods
            .iter()
            .map(|p| (&p.period, p.rows[0].value, p.rows[0].sum))
            .collect::<Vec<_>>(),
        vec![
            (&"2024/02/28".to_string(), 30., 33.),
            (&"2024/02/29".to_string(), 17., 50.),
            (&"2024/03/01".to_string(), 0., 50.)
        ]
    );
    assert_eq!(periods[0].rows[0].dimensions[0].dimension.path, "dev");
    assert_eq!(periods[0].end, periods[1].start);
    let doubled = combine(&periods, &periods, Operator::Add, false, None)?;
    assert_eq!(doubled[1].rows[0].sum, 100.);
    assert!(combine(&periods, &periods, Operator::Divide, false, None).is_err());
    let wide = Filter {
        start: Some("1900-01-01".into()),
        granularity: Granularity::Hourly,
        ..filter()
    };
    assert!(query(&points, &wide, Calendar::Clipped).is_err());
    Ok(())
}
#[test]
fn currency_contract() -> Result<()> {
    let points = vec![
        sample("2024-02-28", 1.),
        sample("2024-02-28", 2.).unit("MKR"),
        Series::single("price", "2024-02-28", "Price", 5.)
            .dimension("priceData", "atlas")
            .unit("DAI"),
    ];
    let q = Filter {
        currency: Some("DAI".into()),
        conversions: vec![Conversion {
            metric: "Price".into(),
            source_currency: "MKR".into(),
        }],
        ..filter()
    };
    let data = multi_currency(&points, &q)?;
    assert_eq!(data[0].rows[0].value, 10.);
    assert_eq!(data[0].rows[0].sum, -1.);
    assert_eq!(data[0].rows[0].unit.as_deref(), Some("DAI"));
    Ok(())
}

#[tokio::test]
async fn sources_reopen_and_authorize_graphql() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = temp.path().join("analytics.sqlite");
    {
        let r = Reactor::builder(ph_examples::registry()?)
            .store(Arc::new(SqliteStore::open(&file).await?))
            .build()?;
        let a = Analytics::new(r.clone());
        let mut events = a.subscribe();
        let rows = [sample("2024-02-28", 2.), sample("2024-02-28", 4.)];
        let (left, right) = tokio::join!(
            a.add_series_values(&rows[..1]),
            a.add_series_values(&rows[1..])
        );
        left?;
        right?;
        assert_eq!(events.recv().await?.source, "plan/1");
    }
    let r = Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(SqliteStore::open(&file).await?))
        .build()?;
    let a = Analytics::new(r.clone());
    let api = ApiBuilder::new(Host::open(r.clone()))
        .graph(a.clone())?
        .build()?;
    let gql = r#"{analytics{ dimensions{name values{path}} series(filter:{start:"2024-02-28",end:"2024-03-02",granularity:daily,metrics:["Budget"],dimensions:[{name:"team",select:"dev",lod:1}]}){period start end rows{dimensions{name path} value sum}}}}"#;
    for route in ["", "analytics"] {
        let r = api.execute(route, Identity::default(), gql).await?;
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        let data = r.data.into_json()?;
        assert_eq!(data["analytics"]["series"][0]["rows"][0]["value"], 6.);
        assert_eq!(
            data["analytics"]["dimensions"][0]["values"][0]["path"],
            "dev/backend/"
        );
    }
    let closed = Host::new(
        r,
        Authorization::new(AuthorizationPolicy::AdminOnly, [], true),
        Credentials::default(),
    );
    let api = ApiBuilder::new(closed).graph(a.clone())?.build()?;
    let blocked = api.execute("", Identity::default(), gql).await?;
    assert!(!blocked.errors.is_empty());
    assert_eq!(a.clear_source("plan/1").await?, 2);
    Ok(())
}

#[tokio::test]
async fn correct_rewind_rebuild_and_revoke_before_processor() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let client = Client::new(r.clone());
    let doc = client.create_named(ph_examples::SPRINT, "sample").await?;
    let key = doc.key();
    let a = Analytics::from_documents(r.clone(), "v1", |_, v| {
        Ok(vec![sample(
            "2024-02-28",
            v["tasks"].as_array().unwrap().len() as f64,
        )])
    });
    let table = a.processor().unwrap();
    let runner = Runner::new(r.clone(), table.clone())?;
    let ctx = Host::open(r.clone()).request(Identity::default());
    let add = Action::new("ADD_TASK", json!({"id":"item","title":"one"}));
    client.apply(&key, add.clone()).await?;
    runner.catch_up().await?;
    assert_eq!(a.series(&ctx, &filter()).await?[0].rows[0].value, 1.);
    client
        .apply(&key, Action::new("RETRACT", json!({"target":add.id})))
        .await?;
    assert!(a.series(&ctx, &filter()).await?.is_empty());
    runner.catch_up().await?;
    assert_eq!(a.series(&ctx, &filter()).await?[0].rows[0].value, 0.);
    runner.reset().await?;
    assert!(table.get(&key).await?.is_none());
    runner.catch_up().await?;
    assert_eq!(a.series(&ctx, &filter()).await?[0].rows[0].value, 0.);
    // The API runs in OPEN mode. Model read permission is still enforced.
    let read = json!({"id":"read","effect":"allow","description":"","capability":{"can":"read"},"principal":{"anyone":true}});
    r.execute(
        &key,
        vec![Action::scoped(
            "auth",
            "INITIALIZE_AUTH",
            json!({"version":1,"grants":[read]}),
        )],
    )
    .await?
    .ensure_applied()?;
    runner.catch_up().await?;
    assert!(!a.series(&ctx, &filter()).await?.is_empty());
    r.pause_projections();
    let h = r
        .submit(
            &key,
            vec![Action::scoped("auth", "REMOVE_GRANT", json!({"id":"read"}))],
        )
        .await?;
    h.written().await?.ensure_applied()?;
    assert!(a.series(&ctx, &filter()).await?.is_empty());
    Ok(())
}

#[test]
fn a_missing_price_leaves_the_other_periods() -> Result<()> {
    let points = vec![
        sample("2024-02-28", 2.).unit("MKR"),
        sample("2024-02-29", 3.).unit("MKR"),
        Series::single("price", "2024-02-29", "Price", 5.)
            .dimension("priceData", "atlas")
            .unit("DAI"),
    ];
    let q = Filter {
        start: None,
        currency: Some("DAI".into()),
        conversions: vec![Conversion {
            metric: "Price".into(),
            source_currency: "MKR".into(),
        }],
        ..filter()
    };
    let data = json!(multi_currency(&points, &q)?);
    let periods = data.as_array().unwrap().iter();
    let values: Vec<_> = periods.map(|p| &p["rows"][0]["value"]).collect();
    assert_eq!(json!(values), json!([null, 15., 0.]));
    // A client in Rust reads the same answer.
    let read: Vec<ph_analytics::Period> = serde_json::from_value(data)?;
    assert!(read[0].rows[0].value.is_nan() && read[1].rows[0].value == 15.);
    Ok(())
}
