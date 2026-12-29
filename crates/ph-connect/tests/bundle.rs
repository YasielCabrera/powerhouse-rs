use anyhow::{Context, Result};
use axum::{
    Router,
    body::Body,
    http::{HeaderValue, Request, StatusCode, header},
    routing::get,
};
use ph_connect::{Bundle, Live, mount, pack};
use std::fs;
use tower::ServiceExt;

#[tokio::test]
async fn serve_exact_assets_and_html_routes_while_preserving_the_api() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("site");
    fs::create_dir_all(dir.join("__reactor_worker__"))?;
    fs::write(dir.join("index.html"), "Connect shell")?;
    fs::write(dir.join("__reactor_worker__/runtime.wasm"), "wasm")?;
    fs::write(dir.join("powerhouse.config.json"), r#"{"connect":{}}"#)?;
    let path = temp.path().join("one.zip");
    let inventory = pack(&dir, &path)?;
    assert_eq!(inventory.files, 3);
    assert_eq!(
        inventory.sha256,
        pack(&dir, &temp.path().join("two.zip"))?.sha256
    );
    assert!(pack(&dir, &path).is_err());
    assert!(Bundle::open(&path, Some("invalid")).is_err());
    let bundle = Bundle::open(&path, Some(&inventory.sha256))?;
    fs::remove_file(&path)?;
    let api = Router::new()
        .route("/", get(|| async { "Explorer" }))
        .route("/d/{id}", get(|| async { "Discovery" }))
        .route("/graphql", get(|| async { "GraphiQL" }));
    let app = mount(api, bundle);
    let request = |path: &str, accept: &str| {
        app.clone().oneshot(
            Request::get(path)
                .header(header::ACCEPT, accept)
                .body(Body::empty())
                .unwrap(),
        )
    };
    for (url, accept, text) in [
        ("/", "*/*", "Connect shell"),
        ("/d/demo", "application/json", "Discovery"),
        ("/d/demo", "text/html;q=0,application/json", "Discovery"),
        ("/d/demo", "text/html", "Connect shell"),
        ("/d/demo/document?theme=dark", "text/html", "Connect shell"),
        ("/graphql", "text/html", "GraphiQL"),
        ("/settings", "text/html", "Connect shell"),
    ] {
        let reply = request(url, accept).await?;
        assert_eq!(reply.status(), StatusCode::OK, "{url}");
        assert_eq!(
            axum::body::to_bytes(reply.into_body(), 100).await?,
            text,
            "{url}"
        );
    }
    for path in [
        "/graphql/missing",
        "/__reactor_worker__/secret",
        "/secret.js",
        "/api/not-found",
        "/attachments/example",
        "/.env",
    ] {
        assert_eq!(
            request(path, "text/html").await?.status(),
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
    let uri = "/__reactor_worker__/runtime.wasm?v=1";
    let asset = request(uri, "*/*").await?;
    assert_eq!(asset.headers()[header::CONTENT_TYPE], "application/wasm");
    assert_eq!(asset.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    let cached = app
        .clone()
        .oneshot(
            Request::get(uri)
                .header(header::IF_NONE_MATCH, &asset.headers()[header::ETAG])
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(cached.status(), StatusCode::NOT_MODIFIED);
    assert!(
        axum::body::to_bytes(cached.into_body(), 1)
            .await?
            .is_empty()
    );
    let head = app.oneshot(Request::head(uri).body(Body::empty())?).await?;
    assert_eq!(head.status(), StatusCode::OK);
    assert!(axum::body::to_bytes(head.into_body(), 1).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_browser_keeps_a_file_whose_name_has_a_hash() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let site = |name: &str, main: &str| -> Result<Router> {
        let dir = temp.path().join(name);
        fs::create_dir_all(dir.join("__reactor_worker__"))?;
        fs::create_dir(dir.join("nested"))?;
        for (path, text) in [
            ("index.html", "<script src=\"/connect/main.js\">"),
            (
                "powerhouse.config.json",
                r#"{"connect":{"app":{"basePath":"/connect"}}}"#,
            ),
            ("main.js", main),
            ("chunk-AB2CD7EF.js", "chunk"),
            ("asset-BROOM567.woff2", "font"),
            // A project can choose such a name for its own picture.
            ("asset-HOMEPAGE.png", "picture"),
            ("nested/chunk-AB2CD7EF.js", "nested"),
            (
                "powerhouse.hashed.json",
                r#"["__reactor_worker__/asset-worker-0a1b.js","asset-BROOM567.woff2","chunk-AB2CD7EF.js"]"#,
            ),
            ("manifest.webmanifest", "{}"),
            ("service-worker.js", "worker"),
            ("__reactor_worker__/reactor.worker.js", "owner"),
            ("__reactor_worker__/asset-worker-0a1b.js", "program"),
        ] {
            fs::write(dir.join(path), text)?;
        }
        let path = temp.path().join(format!("{name}.zip"));
        pack(&dir, &path)?;
        Ok(mount(Router::new(), Bundle::open(&path, None)?))
    };
    let ask = async |app: &Router, path: &str, etag: Option<&HeaderValue>| -> Result<_> {
        let mut request = Request::get(format!("/connect/{path}"))
            .header(header::ACCEPT, "text/html")
            .header(header::ACCEPT_ENCODING, "br, gzip;q=0.8");
        if let Some(etag) = etag {
            request = request.header(header::IF_NONE_MATCH, etag);
        }
        Ok(app.clone().oneshot(request.body(Body::empty())?).await?)
    };
    let one = site("one", "one")?;
    const LASTING: &str = "public, max-age=31536000, immutable";
    let text = Some("Accept-Encoding");
    for (path, cache, vary) in [
        ("", "no-cache", Some("Accept, Accept-Encoding")),
        ("d/demo", "no-cache", Some("Accept, Accept-Encoding")),
        ("index.html", "no-cache", text),
        ("powerhouse.config.json", "no-cache", text),
        ("manifest.webmanifest", "no-cache", text),
        ("service-worker.js", "no-cache", text),
        ("service-worker.js?v=1", "no-cache", text),
        ("main.js", "no-cache", text),
        ("asset-HOMEPAGE.png", "no-cache", None),
        ("nested/chunk-AB2CD7EF.js", "no-cache", text),
        ("__reactor_worker__/reactor.worker.js", "no-cache", text),
        (
            "__reactor_worker__/reactor.worker.js?v=abc",
            "no-cache",
            text,
        ),
        ("chunk-AB2CD7EF.js", LASTING, text),
        ("asset-BROOM567.woff2", LASTING, None),
        ("__reactor_worker__/asset-worker-0a1b.js", LASTING, text),
    ] {
        let first = ask(&one, path, None).await?;
        assert_eq!(first.status(), StatusCode::OK, "{path}");
        let etag = &first.headers()[header::ETAG];
        let second = ask(&one, path, Some(etag)).await?;
        assert_eq!(second.status(), StatusCode::NOT_MODIFIED, "{path}");
        for headers in [first.headers(), second.headers()] {
            assert_eq!(headers[header::CACHE_CONTROL], cache, "{path}");
            let given = headers.get(header::VARY).map(|value| value.to_str());
            assert_eq!(given.transpose()?, vary, "{path}");
        }
    }
    // The next release has another file under the same name.
    let old = ask(&one, "main.js", None).await?;
    let two = site("two", "two")?;
    let new = ask(&two, "main.js", Some(&old.headers()[header::ETAG])).await?;
    assert_eq!(new.status(), StatusCode::OK);
    assert_eq!(axum::body::to_bytes(new.into_body(), 100).await?, "two");
    Ok(())
}

async fn encoded(
    app: Router,
    path: &'static str,
    encoding: &'static str,
) -> Result<(Option<HeaderValue>, axum::body::Bytes)> {
    let request = Request::get(path).header(header::ACCEPT_ENCODING, encoding);
    let reply = app.oneshot(request.body(Body::empty())?).await?;
    let encoding = reply.headers().get(header::CONTENT_ENCODING).cloned();
    let body = axum::body::to_bytes(reply.into_body(), 1_000_000).await?;
    Ok((encoding, body))
}

#[tokio::test]
async fn a_file_is_compressed_once() -> Result<()> {
    use std::{collections::BTreeSet, io::Read};
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("site");
    fs::create_dir(&dir)?;
    let text = "Connect ".repeat(10_000);
    fs::write(dir.join("index.html"), "page")?;
    fs::write(dir.join("main.js"), &text)?;
    let path = temp.path().join("site.zip");
    pack(&dir, &path)?;
    let app = mount(Router::new(), Bundle::open(&path, None)?);
    let mut requests = tokio::task::JoinSet::new();
    for _ in 0..100 {
        requests.spawn(encoded(app.clone(), "/main.js", "gzip, deflate, br"));
    }
    let mut bodies = vec![];
    while let Some(answer) = requests.join_next().await {
        let (encoding, body) = answer??;
        assert_eq!(encoding.context("not compressed")?, "gzip");
        bodies.push(body);
    }
    assert_eq!(bodies.len(), 100);
    // All answers give the same memory, so the work was done once.
    let places: BTreeSet<_> = bodies.iter().map(|body| body.as_ptr()).collect();
    assert_eq!(places.len(), 1);
    let mut plain = String::new();
    flate2::read::GzDecoder::new(&*bodies[0]).read_to_string(&mut plain)?;
    assert_eq!(plain, text);

    // A client that takes no gzip gets the file as it is, and so does everyone
    // when a file would only grow.
    for (path, encoding, expected) in [
        ("/main.js", "br", &*text),
        ("/main.js", "gzip;q=0", &*text),
        ("/index.html", "gzip", "page"),
    ] {
        let (encoding, body) = encoded(app.clone(), path, encoding).await?;
        assert_eq!((encoding, &*body), (None, expected.as_bytes()), "{path}");
    }
    Ok(())
}

#[tokio::test]
async fn a_base_path_moves_the_site_and_not_the_api() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let site = |base: &str, link: &str| -> Result<Bundle> {
        let dir = tempfile::tempdir()?;
        fs::write(
            dir.path().join("index.html"),
            format!(r#"<script src="{link}main.js">"#),
        )?;
        fs::write(dir.path().join("main.js"), "main")?;
        let config = serde_json::json!({"connect":{"app":{"basePath":base}}});
        fs::write(
            dir.path().join("powerhouse.config.json"),
            config.to_string(),
        )?;
        let path = tempfile::NamedTempFile::new_in(&temp)?
            .into_temp_path()
            .to_path_buf();
        pack(dir.path(), &path)?;
        Bundle::open(&path, None)
    };
    let api = || {
        Router::new()
            .route("/", get(|| async { "Explorer" }))
            .route("/d/{id}", get(|| async { "Discovery" }))
            .route("/graphql", get(|| async { "GraphiQL" }))
    };
    let ask = async |app: &Router, path: &str, accept: &str| -> Result<(StatusCode, String)> {
        let reply = app
            .clone()
            .oneshot(
                Request::get(path)
                    .header(header::ACCEPT, accept)
                    .body(Body::empty())?,
            )
            .await?;
        let to = reply.headers().get(header::LOCATION).cloned();
        let status = reply.status();
        let body = axum::body::to_bytes(reply.into_body(), 1000).await?;
        Ok((
            status,
            match to {
                Some(to) => to.to_str()?.into(),
                None => String::from_utf8(body.to_vec())?,
            },
        ))
    };
    let page = r#"<script src="/connect/main.js">"#;
    let bundle = site("connect", "/connect/")?;
    assert_eq!(bundle.base(), "/connect/");
    let app = mount(api(), bundle);
    // A server prefix is part of the public path, so the base path has it too.
    let nested = Router::new().nest_service(
        "/team",
        mount(api(), site("/team/connect/", "/team/connect/")?),
    );
    let start = r#"<script src="/team/main.js">"#;
    let whole = Router::new().nest_service("/team", mount(api(), site("/team", "/team/")?));
    for (app, path, accept, status, text) in [
        (&app, "/connect/", "text/html", 200, page),
        (&app, "/connect/d/demo/file", "text/html", 200, page),
        (&app, "/connect/main.js", "*/*", 200, "main"),
        (
            &app,
            "/connect?theme=dark",
            "*/*",
            307,
            "/connect/?theme=dark",
        ),
        (&app, "/", "text/html", 307, "/connect/"),
        (&app, "/", "*/*", 200, "Explorer"),
        (&app, "/main.js", "*/*", 404, ""),
        (&app, "/settings", "text/html", 404, ""),
        (&app, "/connect/graphql", "text/html", 404, ""),
        (&app, "/d/demo", "text/html", 200, "Discovery"),
        (&app, "/graphql", "text/html", 200, "GraphiQL"),
        (&nested, "/team/connect/main.js", "*/*", 200, "main"),
        (&nested, "/team/connect", "text/html", 307, "/team/connect/"),
        (&nested, "/team/graphql", "*/*", 200, "GraphiQL"),
        (&whole, "/team/main.js", "*/*", 200, "main"),
        (&whole, "/team", "text/html", 307, "/team/"),
        (&whole, "/team/", "text/html", 200, start),
        (&whole, "/team/graphql/nothing", "text/html", 404, ""),
        (&whole, "/team/d/demo", "*/*", 200, "Discovery"),
    ] {
        let reply = ask(app, path, accept).await?;
        assert_eq!((reply.0.as_u16(), &*reply.1), (status, text), "{path}");
    }
    // An earlier build copied the setting and kept its files at the root.
    for path in ["/connect", "/graphql", "/a b"] {
        assert_eq!(site(path, "/")?.base(), "/");
    }
    let error = site("/graphql", "/graphql/").err().context("accepted")?;
    assert!(
        error.to_string().contains("connect.app.basePath"),
        "{error}"
    );
    for path in ["/graphql", "/d", "/a b", "/../up", "/__x"] {
        let config = serde_json::json!({"connect":{"app":{"basePath":path}}});
        let error = ph_connect::base_path(&config).err().context("accepted")?;
        let error = error.to_string();
        assert!(error.contains("connect.app.basePath"), "{error}");
    }
    Ok(())
}

#[test]
fn a_deployment_changes_only_what_the_build_leaves_open() -> Result<()> {
    use serde_json::{Value, json};
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("site");
    fs::create_dir(&dir)?;
    fs::write(dir.join("index.html"), "page")?;
    let packaged = json!({"schemaVersion":2,"packages":[],"connect":{
        "app":{"basePath":"/","logLevel":"info","offline":false},
        "instance":{"namespace":"field","reactorWorker":true},
        "renown":{"url":"https://one.example","chainId":1},
        "drives":{"defaultDrives":[{"url":"${origin}/d/one"}]},
        "reactor":{"featureFlags":{"authGroups":true}}}});
    fs::write(dir.join("powerhouse.config.json"), packaged.to_string())?;
    let path = temp.path().join("site.zip");
    pack(&dir, &path)?;
    let site = |settings: &Value| Bundle::open(&path, None)?.with_settings(settings);
    let served = |settings: Value| -> Result<Value> {
        site(&settings)?.configuration().context("no configuration")
    };
    let error = |settings: &Value| format!("{:#}", site(settings).err().unwrap());

    // Lists are replaced and null keeps a value, as in the TypeScript container.
    let mut expected = packaged.clone();
    expected["connect"]["renown"]["url"] = "https://two.example".into();
    expected["connect"]["drives"]["defaultDrives"] =
        json!([{"url":"https://two.example/d/x","name":"X"}]);
    expected["connect"]["sentry"] = json!({"dsn":"https://key@sentry.example/1"});
    let settings = json!({"connect":{
        "renown":{"url":"https://two.example","chainId":null,"switchboardUrl":null},
        "drives":{"defaultDrives":[{"url":"https://two.example/d/x","name":"X"}]},
        "sentry":{"dsn":"https://key@sentry.example/1"}}});
    assert_eq!(served(settings)?, expected);
    // A copy of the packaged file changes nothing, nor does the form of the
    // path that the project file has.
    assert_eq!(served(packaged.clone())?, packaged);
    let authored = json!({"connect":{"app":{"basePath":""}}});
    assert_eq!(served(authored)?, packaged);
    // A site with the workflow screens accepts the setting that built it. The
    // file does not repeat it, because a kept client of an earlier site reads it.
    let screens = |on: bool| json!({"connect":{"app":{"workflowsEnabled":on}}});
    let mut built = packaged.clone();
    built["connect"]["app"]["workflowScreens"] = true.into();
    let folder = temp.path().join("screens");
    fs::create_dir(&folder)?;
    fs::write(folder.join("index.html"), "page")?;
    fs::write(folder.join("powerhouse.config.json"), built.to_string())?;
    let archive = temp.path().join("screens.zip");
    pack(&folder, &archive)?;
    let apply = |on| Bundle::open(&archive, None)?.with_settings(&screens(on));
    assert_eq!(apply(true)?.configuration(), Some(built));
    let refused = format!("{:#}", apply(false).err().unwrap());
    assert!(refused.contains("workflowsEnabled"), "{refused}");
    let refused = error(&screens(true));
    assert!(refused.contains("workflowsEnabled"), "{refused}");
    // An empty address turns off what the build turned on.
    let off = json!({"connect":{"renown":{"url":"","adapters":{"privy":{"clientId":"a"}}}}});
    assert_eq!(served(off)?["connect"]["renown"]["url"], "");
    for origin in ["https://hub.example", "http://127.0.0.1:4001/", "*"] {
        let drives = json!({"connect":{"drives":{"allowedOrigins":[origin]}}});
        let served = served(drives)?;
        assert_eq!(served["connect"]["drives"]["allowedOrigins"][0], origin);
    }

    for (key, settings) in [
        (
            "connect.instance.namespace",
            json!({"connect":{"instance":{"namespace":"b"}}}),
        ),
        (
            "connect.instance.storage",
            json!({"connect":{"instance":{"storage":"memory"}}}),
        ),
        (
            "connect.reactor.featureFlags",
            json!({"connect":{"reactor":{"featureFlags":{"authGroups":false}}}}),
        ),
        (
            "connect.reactor.createSignaturePolicy",
            json!({"connect":{"reactor":{"createSignaturePolicy":"legacy"}}}),
        ),
        (
            "connect.app.basePath",
            json!({"connect":{"app":{"basePath":"/x"}}}),
        ),
        (
            "connect.app.studioMode",
            json!({"connect":{"app":{"studioMode":true}}}),
        ),
        (
            "connect.app.offline",
            json!({"connect":{"app":{"offline":true}}}),
        ),
        (
            "connect.packages.externalEnabled",
            json!({"connect":{"packages":{"externalEnabled":true}}}),
        ),
        (
            "packages",
            json!({"packages":[{"packageName":"@acme/todo"}]}),
        ),
        (
            "packageRegistryUrl",
            json!({"packageRegistryUrl":"https://registry.example"}),
        ),
        (
            "connect.drives.defaultDrives[0].id",
            json!({"connect":{"drives":{"defaultDrives":[{"local":true,"id":"a"}]}}}),
        ),
        (
            "connect.drives.defaultDrives[0].url",
            json!({"connect":{"drives":{"defaultDrives":[{"name":"a"}]}}}),
        ),
        (
            "connect.drives.defaultDrives[0]",
            json!({"connect":{"drives":{"defaultDrives":[null]}}}),
        ),
        (
            "connect.drives.allowedOrigins must be a list",
            json!({"connect":{"drives":{"allowedOrigins":"*"}}}),
        ),
        (
            "connect.drives.allowedOrigins[0] must be an origin",
            json!({"connect":{"drives":{"allowedOrigins":["https://hub.example/d/x"]}}}),
        ),
        (
            "connect.drives.allowedOrigins[1] must be an origin",
            json!({"connect":{"drives":{"allowedOrigins":["*", "https://*.example"]}}}),
        ),
        (
            "connect.renown.chainId",
            json!({"connect":{"renown":{"chainId":"1"}}}),
        ),
        (
            "connect.renown.url",
            json!({"connect":{"renown":{"url":"javascript:alert(1)"}}}),
        ),
        (
            "connect.home.background.layers[0].src",
            json!({"connect":{"home":{"background":{"layers":[{"src":"a.png"}]}}}}),
        ),
        ("connect.colour", json!({"connect":{"colour":"red"}})),
        ("must be a JSON object", json!([])),
    ] {
        let error = error(&settings);
        assert!(error.contains(key), "{key}: {error}");
    }
    Ok(())
}

#[test]
fn reject_nonpublic_input_before_publishing() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let output = temp.path().join("site.zip");
    let root = temp.path().join("web");
    fs::create_dir_all(root.join("api"))?;
    assert!(pack(&root, &output).is_err());
    fs::write(root.join("index.html"), "home")?;
    for path in [
        ".env",
        "api/secret.js",
        "database.db",
        "app-key.der",
        "powerhouse.config.json",
    ] {
        fs::write(root.join(path), "sensitive")?;
        assert!(pack(&root, &output).is_err());
        assert!(!output.exists());
        fs::remove_file(root.join(path))?;
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.join("index.html"), root.join("copy.html"))?;
        assert!(pack(&root, &output).is_err());
    }
    Ok(())
}

#[test]
fn compiler_shell_is_digest_pinned_and_cannot_be_served_as_an_app() -> Result<()> {
    use ph_connect::Shell;
    let dir = tempfile::tempdir()?;
    let src = dir.path().join("src");
    let target = dir.path().join("shell.zip");
    fs::create_dir(&src)?;
    for name in [
        "connect.js",
        "generic.js",
        "design.js",
        "workbox.js",
        "style.css",
        "template.html",
        "chunk-A2345YMY.js",
        "asset-BROOM567.woff2",
        "NOTICE.txt",
        "LICENSE.txt",
        "licenses.json",
        "icon.ico",
        "pwa-192x192.png",
        "pwa-512x512.png",
        "pwa-512x512-maskable.png",
        "document-icon-192x192.png",
        "document-icon-512x512.png",
    ] {
        fs::write(src.join(name), name)?;
    }
    let manifest = serde_json::json!({"format":"ph-connect-shell","license":"AGPL-3.0-only",
        "schemaVersion":4,"rpc":4,"version":"1.0.0","revision":"a".repeat(40)});
    fs::write(src.join("ph-shell.json"), manifest.to_string())?;
    let record = Shell::pack(&src, &target)?;
    let batch = Shell::open(&target, Some(&record.sha256))?;
    assert_eq!(batch.info.version, "1.0.0");
    let scratch = batch.materialize()?;
    assert_eq!(
        fs::read_to_string(scratch.path().join("connect.js"))?,
        "connect.js"
    );
    assert!(Shell::open(&target, Some(&"b".repeat(64))).is_err());
    assert!(Bundle::open(&target, None).is_err());
    let invalid = dir.path().join("invalid.zip");
    fs::create_dir(src.join("nested"))?;
    for name in [
        "index.html",
        "powerhouse.config.json",
        "server.key",
        "app.js",
        "nested/connect.js",
    ] {
        fs::write(src.join(name), "private")?;
        assert!(Shell::pack(&src, &invalid).is_err());
        assert!(!invalid.exists());
        fs::remove_file(src.join(name))?;
    }
    for (key, value, reason) in [
        ("rpc", 3, "unsupported Connect shell"),
        ("schemaVersion", 2, "Build it again"),
    ] {
        let mut wrong = manifest.clone();
        wrong[key] = value.into();
        fs::write(src.join("ph-shell.json"), wrong.to_string())?;
        let error = Shell::pack(&src, &invalid).unwrap_err().to_string();
        assert!(error.contains(reason), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn pages_have_a_security_policy_that_an_operator_can_change() -> Result<()> {
    use serde_json::{Value, json};
    const PAGE: &str = "<html><head><meta charset=\"UTF-8\"><script>\r\nstart()</script>\
        <script src=\"/main.js\"></script></head></html>";
    // `printf '\nstart()' | openssl dgst -sha256 -binary | base64`
    const SCRIPT: &str = "'sha256-v9I7stULgfThDxa5cFREK9EfzkAa0oSvDaC7lXWqfCA='";
    let default = format!(
        "script-src 'self' 'unsafe-eval' 'wasm-unsafe-eval' {SCRIPT}; \
         worker-src 'self' blob:; object-src 'none'; base-uri 'self'; frame-ancestors 'self'"
    );
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("site");
    fs::create_dir(&dir)?;
    fs::write(dir.join("main.js"), "main")?;
    // The tag is for another server. It has no rule that needs a header.
    let tagged = ph_connect::protect(PAGE)?;
    let tag = default.split("; frame").next().unwrap();
    assert!(tagged.contains(&format!("content=\"{tag}\"><script>")));
    assert!(tagged.starts_with("<html><head><meta charset=\"UTF-8\"><meta "));
    assert_eq!(ph_connect::protect(&tagged)?, tagged);
    fs::write(dir.join("index.html"), &tagged)?;
    let path = temp.path().join("site.zip");
    pack(&dir, &path)?;

    let ask = async |change: Value, path_: &str, accept: &str, etag: Option<_>| -> Result<_> {
        let api = Router::new().route("/d/{id}", get(|| async { "Discovery" }));
        let site = Bundle::open(&path, None)?.with_policy(&change)?;
        let mut request = Request::get(path_).header(header::ACCEPT, accept);
        if let Some(etag) = etag {
            request = request.header(header::IF_NONE_MATCH, etag);
        }
        let reply = mount(api, site)
            .oneshot(request.body(Body::empty())?)
            .await?;
        let headers = reply.headers();
        let policy = headers
            .get(header::CONTENT_SECURITY_POLICY)
            .map(|v| v.to_str().unwrap().to_owned());
        let etag = headers.get(header::ETAG).cloned();
        let status = reply.status();
        let body = axum::body::to_bytes(reply.into_body(), 1000).await?;
        Ok((policy, etag, status, String::from_utf8(body.to_vec())?))
    };
    let mut current = None;
    for page in ["/", "/index.html", "/d/demo/document"] {
        let (policy, etag, _, body) = ask(Value::Null, page, "text/html", None).await?;
        assert_eq!(policy.as_deref(), Some(&*default), "{page}");
        assert_eq!(body, PAGE, "{page}");
        current = etag;
    }
    for (page, accept) in [("/main.js", "*/*"), ("/d/demo", "application/json")] {
        assert_eq!(ask(Value::Null, page, accept, None).await?.0, None);
    }
    // A browser with a copy of the page gets a changed policy too.
    let fresh = ask(Value::Null, "/", "text/html", current.clone()).await?;
    assert_eq!(fresh.2, StatusCode::NOT_MODIFIED);
    assert_eq!(fresh.0.as_deref(), Some(&*default));
    let extended = json!({
        "frame-ancestors": ["https://studio.example"],
        "object-src": "https://media.example",
        "img-src": ["'self'", "data:"],
    });
    let changed = ask(extended, "/", "text/html", current).await?;
    assert_eq!(changed.2, StatusCode::OK);
    assert_eq!(
        changed.0.unwrap(),
        default.replace("'none'", "https://media.example")
            + " https://studio.example; img-src 'self' data:"
    );
    let loose = json!({"script-src": ["'unsafe-inline'"]});
    let loose = ask(loose, "/", "text/html", None).await?.0.unwrap();
    assert!(
        loose.starts_with("script-src 'self' 'unsafe-eval' 'wasm-unsafe-eval' 'unsafe-inline';")
    );
    let own = "default-src 'self'";
    let replaced = ask(json!(own), "/", "text/html", None).await?;
    assert_eq!(replaced.0.as_deref(), Some(own));
    let off = ask(json!(false), "/", "text/html", None).await?;
    assert_eq!((off.0, &*off.3), (None, PAGE));

    for (text, change) in [
        (
            "frame-ancestors",
            json!({"frame-ancestors": ["a.example; img-src *"]}),
        ),
        ("frame-ancestors", json!({"frame-ancestors": ["'none'"]})),
        ("img-src", json!({"img-src": 1})),
        ("Img Src", json!({"Img Src": ["a.example"]})),
        ("line break", json!("img-src *\nX-Other: 1")),
        ("empty", json!("")),
        ("false", json!(true)),
    ] {
        let error = Bundle::open(&path, None)?.with_policy(&change).err();
        let error = format!("{:#}", error.context("accepted")?);
        assert!(error.contains(text), "{text}: {error}");
    }
    Ok(())
}

#[test]
fn a_site_names_the_drives_of_its_server() -> Result<()> {
    use serde_json::json;
    use std::collections::BTreeMap;
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("site");
    fs::create_dir(&dir)?;
    fs::write(dir.join("index.html"), "page")?;
    let packaged = json!({
        "list": [{"url": "${origin}/d/${drive:one}"}, "${drive:two}-${drive:one}!", 3],
        "record": {"${drive:two}": true, "plain": "${origin}"},
    });
    fs::write(dir.join("powerhouse.config.json"), packaged.to_string())?;
    let path = temp.path().join("site.zip");
    pack(&dir, &path)?;
    let site = |ids: &[(&str, &str)]| {
        let ids = ids
            .iter()
            .map(|(slug, id)| (slug.to_string(), id.to_string()));
        Bundle::open(&path, None)?.with_drives(&ids.collect::<BTreeMap<_, _>>())
    };
    let served = site(&[("one", "id-1"), ("two", "id-2")])?;
    let expected = json!({
        "list": [{"url": "${origin}/d/id-1"}, "id-2-id-1!", 3],
        "record": {"id-2": true, "plain": "${origin}"},
    });
    assert_eq!(served.configuration(), Some(expected));
    let error = site(&[("one", "id-1")]).err().context("accepted")?;
    assert!(error.to_string().contains("the drive two"), "{error}");
    Ok(())
}

/// Another program can serve the files, but not what needs a header or an id.
#[test]
fn a_published_site_has_the_files_and_names_the_rest() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path().join("site");
    fs::create_dir_all(dir.join("assets"))?;
    fs::write(dir.join("index.html"), "<script src=\"/connect/main.js\">")?;
    fs::write(dir.join("main.js"), "main")?;
    fs::write(dir.join("assets/large.bin"), [0; 100])?;
    let config = r#"{"connect":{"app":{"basePath":"/connect"},"home":"${drive:one}"}}"#;
    fs::write(dir.join("powerhouse.config.json"), config)?;
    let path = temp.path().join("site.zip");
    pack(&dir, &path)?;
    let bundle = Bundle::open(&path, None)?;
    let out = temp.path().join("out");

    let error = bundle.publish(&out, "one".into(), 99).err();
    let error = error.context("accepted")?.to_string();
    assert!(
        error.contains("assets/large.bin") && error.contains("99"),
        "{error}"
    );

    let site = bundle.publish(&out, "one".into(), 100)?;
    assert_eq!(fs::read(out.join("connect/main.js"))?, b"main");
    assert!(out.join("connect/assets/large.bin").exists());
    let stored: ph_connect::Published =
        serde_json::from_slice(&fs::read(out.join("__ph/site.json"))?)?;
    for site in [&site, &stored] {
        assert_eq!((&*site.settings, &*site.base), ("one", "/connect/"));
        assert!(site.drives && site.reserved.iter().any(|name| name == "graphql"));
        let names: Vec<_> = site.pages.keys().collect();
        assert_eq!(names, ["index.html", "powerhouse.config.json"]);
        assert!(site.pages["index.html"].policy.is_some());
        for name in names {
            assert!(!out.join("connect").join(name).exists(), "{name}");
        }
    }
    let ids = [("one".to_owned(), "id-1".to_owned())].into();
    let filled = stored.with_drives(&ids)?;
    let page = filled.configuration().context("no configuration")?;
    assert!(page.text.contains("\"id-1\"") && !filled.drives);
    assert_ne!(page.etag, site.pages["powerhouse.config.json"].etag);
    // A second site never mixes with the first one.
    assert!(bundle.publish(&out, "two".into(), 100).is_err());
    Ok(())
}

#[tokio::test]
async fn an_open_page_of_a_live_site_learns_about_the_next_build() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let site = |name: &str| -> Result<Bundle> {
        let dir = temp.path().join(name);
        fs::create_dir(&dir)?;
        let page = format!("<html><head><title>{name}</title></head></html>");
        fs::write(dir.join("index.html"), page)?;
        let config = r#"{"connect":{"app":{"offline":true}}}"#;
        fs::write(dir.join("powerhouse.config.json"), config)?;
        fs::write(dir.join("service-worker.js"), "")?;
        let path = temp.path().join(format!("{name}.zip"));
        let inventory = pack(&dir, &path)?;
        Bundle::open(&path, Some(&inventory.sha256))
    };
    let (one, two) = (site("one")?, site("two")?);
    let versions = [&one, &two].map(|site| site.inventory.sha256.clone());
    let live = Live::new(one.clone())?;
    let get = async |router: &Router, path: &str| -> Result<(StatusCode, String, String)> {
        let request = Request::get(path).header(header::ACCEPT, "text/html");
        let reply = router.clone().oneshot(request.body(Body::empty())?).await?;
        let status = reply.status();
        let etag = reply.headers().get(header::ETAG);
        let etag = etag.map_or("", |tag| tag.to_str().unwrap()).to_owned();
        let body = axum::body::to_bytes(reply.into_body(), 10_000).await?;
        Ok((status, etag, String::from_utf8(body.to_vec())?))
    };
    let router = live.router();
    let (_, tag, page) = get(&router, "/").await?;
    assert!(page.contains(r#"<head><script async src="/__ph-reload.js"></script><title>one"#));
    let (_, _, script) = get(&router, "/__ph-reload.js").await?;
    assert!(script.contains(&versions[0]) && !script.contains("PH_VERSION"));
    let (_, _, config) = get(&router, "/powerhouse.config.json").await?;
    assert!(config.contains(r#""offline": false"#), "{config}");
    assert_eq!(get(&router, "/__ph-reload.txt").await?.2, versions[0]);

    assert!(!live.replace(one.clone())?);
    assert!(live.replace(two)?);
    assert_eq!(get(&router, "/__ph-reload.txt").await?.2, versions[1]);
    assert!(get(&router, "/").await?.2.contains("<title>two"));

    // Without the watch mode, a page has none of this, and a browser does not
    // take its stored copy with the script for the page.
    let normal = mount(Router::new(), one);
    let (status, _, _) = get(&normal, "/__ph-reload.txt").await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, other, page) = get(&normal, "/").await?;
    assert!(!page.contains("__ph-reload") && other != tag);
    Ok(())
}
