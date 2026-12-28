//! What a caller without a token can read. "What anonymous callers can read"
//! in docs/operations.md has the same list, so change both together.
use anyhow::{Context, Result};
use ph_identity::AuthorizationPolicy;
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::{AppKey, Approved, Claims, now};
use ph_switchboard::{Config, Switchboard};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const ADMIN: &str = "0x0000000000000000000000000000000000001234";
const INTROSPECTION: &str = "{__schema{queryType{name}types{kind name fields{name args{name type{...T}}type{...T}}inputFields{name type{...T}}enumValues{name}possibleTypes{name}}}}fragment T on __Type{kind name ofType{kind name ofType{kind name ofType{kind name}}}}";

struct Server {
    server: Switchboard,
    /// The ID of a private document.
    document: String,
    admin: String,
    _files: tempfile::TempDir,
}

/// A server with every part that has a graph, a package and a private document.
async fn server(change: impl FnOnce(&mut Config)) -> Result<Server> {
    let files = tempfile::tempdir()?;
    std::fs::write(
        files.path().join("quiet.mjs"),
        "export const quiet = () => ({ onOperations() {} });",
    )?;
    let mut package = PackageManifest::new("planning");
    package.artifacts = vec![Artifact::capture(files.path(), "quiet.mjs")?];
    package.extensions = vec![ExtensionEntry {
        kind: "processor".into(),
        path: "quiet.mjs".into(),
        export: "quiet".into(),
        options: json!({}),
    }];
    let manifest = files.path().join("package.json");
    std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
    let mut config = Config::default();
    config.node.memory = true;
    config.node.examples = true;
    config.node.catalog = vec![Approved::local(&manifest)];
    config.node.renown_directory = Some(serde_json::from_value(
        json!({"chainId":1,"accounts":[ADMIN]}),
    )?);
    config.server.port = 0;
    config.server.drive_nodes = true;
    config.server.inspection_admin = true;
    config.workflow_runtime = Some(true);
    config.authorization.admins = vec![ADMIN.into()];
    change(&mut config);
    let server = Switchboard::start(config).await?;
    let key = AppKey::generate();
    let account = Claims {
        address: ADMIN.into(),
        chain_id: 1,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    };
    server.app.api.host.credentials.grant(&account, None)?;
    let admin = key.bearer(ADMIN, "eip155", 1, now(), 600, None)?;
    let install = r#"mutation{Packages{installPackage(name:"planning"){documentModelsLoaded}}}"#;
    let installed = ask(&server, "", install, Some(&admin)).await?;
    assert!(installed["errors"].is_null(), "{installed}");
    let create = r#"mutation{Sprint{createDocument(name:"confidential",slug:"confidential"){id}}}"#;
    let created = ask(&server, "", create, Some(&admin)).await?;
    let document = created["data"]["Sprint"]["createDocument"]["id"].as_str();
    Ok(Server {
        document: document.with_context(|| created.to_string())?.to_owned(),
        server,
        admin,
        _files: files,
    })
}
async fn ask(server: &Switchboard, route: &str, query: &str, auth: Option<&str>) -> Result<Value> {
    let mut request = Client::new()
        .post(format!("{}/graphql{route}", server.url()))
        .json(&json!({"query":query}));
    if let Some(token) = auth {
        request = request.header("authorization", token);
    }
    Ok(request.send().await?.json().await?)
}

/// Builds a query for every field of a graph from its own description.
struct Graph<'a> {
    types: BTreeMap<&'a str, &'a Value>,
    /// Used for every text and ID, so that a lookup finds a real document.
    document: &'a str,
}
impl<'a> Graph<'a> {
    fn new(schema: &'a Value, document: &'a str) -> Self {
        let types = schema["types"].as_array().into_iter().flatten();
        Self {
            types: types.map(|t| (t["name"].as_str().unwrap(), t)).collect(),
            document,
        }
    }
    fn named(kind: &Value) -> &str {
        match kind["name"].as_str() {
            Some(name) => name,
            None => Self::named(&kind["ofType"]),
        }
    }
    fn value(&self, kind: &Value) -> String {
        match kind["kind"].as_str().unwrap() {
            "NON_NULL" => self.value(&kind["ofType"]),
            "LIST" => format!("[{}]", self.value(&kind["ofType"])),
            "ENUM" => {
                let known = self.types[kind["name"].as_str().unwrap()];
                known["enumValues"][0]["name"].as_str().unwrap().to_owned()
            }
            "INPUT_OBJECT" => {
                let known = self.types[kind["name"].as_str().unwrap()];
                format!("{{{}}}", self.arguments(&known["inputFields"]))
            }
            _ => match kind["name"].as_str().unwrap() {
                "Int" | "Float" => "1".into(),
                "Boolean" => "true".into(),
                "DateTime" => r#""2026-01-01T00:00:00.000Z""#.into(),
                name if name.starts_with("JSON") => "{}".into(),
                _ => json!(self.document).to_string(),
            },
        }
    }
    fn arguments(&self, list: &Value) -> String {
        let list = list.as_array().into_iter().flatten();
        // The resolvers of these need a value, but the schema does not say so.
        let needed = |arg: &Value| {
            let name = arg["name"].as_str().unwrap();
            name.ends_with("dOrSlug") || name == "search" || name == "parentId"
        };
        list.filter(|arg| arg["type"]["kind"] == "NON_NULL" || needed(arg))
            .map(|arg| {
                let name = arg["name"].as_str().unwrap();
                format!("{name}:{}", self.value(&arg["type"]))
            })
            .collect::<Vec<_>>()
            .join(",")
    }
    /// The field with everything below it, up to a depth.
    fn field(&self, field: &Value, depth: u8) -> Option<String> {
        let known = self.types[Self::named(&field["type"])];
        let args = self.arguments(&field["args"]);
        let mut text = field["name"].as_str().unwrap().to_owned();
        if !args.is_empty() {
            text += &format!("({args})");
        }
        match known["kind"].as_str().unwrap() {
            "UNION" | "INTERFACE" => text += "{__typename}",
            "OBJECT" if depth == 0 => return None,
            "OBJECT" => {
                let fields = known["fields"].as_array().unwrap();
                let below: Vec<_> = fields
                    .iter()
                    .filter_map(|field| self.field(field, depth - 1))
                    .collect();
                if below.is_empty() {
                    return None;
                }
                text += &format!("{{{}}}", below.join(" "));
            }
            _ => {}
        }
        Some(text)
    }
}

/// The path of every value. A list counts as one place. Null says nothing,
/// and it is also the answer for data that the caller may not read.
fn values(path: &str, value: &Value, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(fields) => {
            for (name, value) in fields {
                // An empty page says that it has a page before it.
                let empty_page = name == "hasPreviousPage"
                    || (["hasNextPage", "hasMore"].contains(&name.as_str()) && value == false);
                if !empty_page {
                    values(&format!("{path}.{name}"), value, found);
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| values(path, item, found)),
        Value::Null => {}
        _ if path.ends_with(".__typename") => {}
        _ => {
            found.insert(path.to_owned());
        }
    }
}

/// What one caller gets from the queries of all graphs.
#[derive(Default)]
struct Answers {
    values: BTreeSet<String>,
    /// The query with the code of its error.
    errors: BTreeMap<String, String>,
    /// Queries that answer without a value and without an error.
    empty: BTreeSet<String>,
}
async fn read(server: &Server, auth: Option<&str>) -> Result<Answers> {
    let Server {
        server, document, ..
    } = server;
    let mut answers = Answers::default();
    for route in server.app.api.routes() {
        let answer = ask(server, &format!("/{route}"), INTROSPECTION, auth).await?;
        let schema = &answer["data"]["__schema"];
        let graph = Graph::new(schema, document);
        let query = schema["queryType"]["name"].as_str();
        let query = graph.types[query.with_context(|| format!("{route}: {answer}"))?];
        for root in query["fields"].as_array().context("fields")? {
            let known = graph.types[Graph::named(&root["type"])];
            // Some graphs have their queries below one field.
            let inner = known["fields"].as_array().into_iter().flatten();
            let takes_arguments =
                |field: &Value| field["args"].as_array().is_some_and(|a| !a.is_empty());
            let nested = !takes_arguments(root) && inner.clone().any(takes_arguments);
            let name = root["name"].as_str().unwrap();
            let queries: Vec<(String, String)> = if nested {
                let below = inner.map(|field| {
                    let text = graph.field(field, 4).unwrap();
                    let label = format!("{route}.{name}.{}", field["name"].as_str().unwrap());
                    (label, format!("{{{name}{{{text}}}}}"))
                });
                below.collect()
            } else {
                let text = graph.field(root, 4).context("a query")?;
                vec![(format!("{route}.{name}"), format!("{{{text}}}"))]
            };
            for (label, text) in queries {
                let answer = ask(server, &format!("/{route}"), &text, auth).await?;
                let mut found = BTreeSet::new();
                values(&route, &answer["data"], &mut found);
                if let Some(error) = answer["errors"].get(0) {
                    let code = error["extensions"]["code"].as_str().unwrap_or_default();
                    answers.errors.insert(label, code.to_owned());
                } else if found.is_empty() {
                    answers.empty.insert(label);
                }
                answers.values.append(&mut found);
            }
        }
    }
    Ok(answers)
}

/// What the graphs of a restricted server tell everybody.
const PUBLIC: &[&str] = &[
    // The SDL of each graph with models.
    "connection._service.sdl",
    "document-drive._service.sdl",
    "files._service.sdl",
    "points-ledger._service.sdl",
    "r._service.sdl",
    "reactor-drive._service.sdl",
    "reactor-group._service.sdl",
    "sprint._service.sdl",
    "workflow._service.sdl",
    // The installed models and packages.
    "inspection.inspection.documentModels.documentType",
    "inspection.inspection.documentModels.name",
    "inspection.inspection.documentModels.supportedVersions",
    "inspection.inspection.documentModels.version",
    "packages.Packages.installedPackages.installedAt",
    "packages.Packages.installedPackages.name",
    "packages.Packages.installedPackages.registryUrl",
    "r.documentModels.items.id",
    "r.documentModels.items.name",
    "r.documentModels.items.namespace",
    "r.documentModels.items.specification.modules.description",
    "r.documentModels.items.specification.modules.id",
    "r.documentModels.items.specification.modules.name",
    "r.documentModels.items.specification.modules.operations.description",
    "r.documentModels.items.specification.modules.operations.errors.code",
    "r.documentModels.items.specification.modules.operations.errors.description",
    "r.documentModels.items.specification.modules.operations.errors.id",
    "r.documentModels.items.specification.modules.operations.errors.name",
    "r.documentModels.items.specification.modules.operations.id",
    "r.documentModels.items.specification.modules.operations.name",
    "r.documentModels.items.specification.modules.operations.schema",
    "r.documentModels.items.specification.modules.operations.scope",
    "r.documentModels.items.specification.modules.operations.template",
    "r.documentModels.items.specification.state.global.initialValue",
    "r.documentModels.items.specification.state.global.schema",
    "r.documentModels.items.specification.state.local.initialValue",
    "r.documentModels.items.specification.state.local.schema",
    "r.documentModels.items.specification.version",
    // The version, the storage engine, and the defaults for new documents.
    "inspection.inspection.info.storage.durable",
    "inspection.inspection.info.storage.engine",
    "inspection.inspection.info.storage.persistence",
    "inspection.inspection.info.storage.selfHeal",
    "inspection.inspection.info.syncChannels",
    "inspection.inspection.info.workflows",
    "inspection.inspection.loadsModelsOnDemand",
    "sync-admin._ready",
    "system.system.gitHash",
    "system.system.version",
    // The caller may not use the private document: both are false.
    "auth.canExecuteOperation",
    "r.documentServed",
    // A job that is unknown or on a private document. The answer is the same.
    "r.jobStatus.completedAt",
    "r.jobStatus.consistencyToken.createdAtUtcIso",
    "r.jobStatus.consistencyToken.version",
    "r.jobStatus.createdAt",
    "r.jobStatus.documentId",
    "r.jobStatus.error",
    "r.jobStatus.errorName",
    "r.jobStatus.id",
    "r.jobStatus.meta.batchId",
    "r.jobStatus.meta.batchJobIds",
    "r.jobStatus.status",
    // Whether workflows run, and whether the server checks who uses them.
    "workflow-runtime.workflowRuntime.authEnforcement",
    "workflow-runtime.workflowRuntime.health",
];
/// Queries that anybody can call, and that refuse the arguments of this test.
/// The first two need a channel that the caller opened. The others answer
/// with public credentials and profiles.
const OTHER_ERRORS: &[&str] = &[
    "r.peerAgreement",
    "r.pollSyncEnvelopes",
    "renown.renownCredentials",
    "renown.renownUsers",
];
/// This server has nothing that these could return, not even to an
/// administrator. They return drives, documents of other types, held
/// operations and one package.
const UNUSED: &[&str] = &[
    "connection.Connection.documents",
    "document-drive.DocumentDrive.documents",
    "files.Files.documents",
    "inspection.inspection.drives",
    "packages.Packages.installedPackage",
    "points-ledger.PointsLedger.documents",
    "r.driveDescendants",
    "r.driveNode",
    "r.driveNodes",
    "reactor-drive-nodes.reactorDrive",
    "reactor-drive-nodes.reactorDriveDescendants",
    "reactor-drive-nodes.reactorDriveNode",
    "reactor-drive.ReactorDrive.documents",
    "reactor-group.ReactorGroup.documents",
    "workflow.Workflow.documents",
];

fn list<T: AsRef<str>>(items: impl IntoIterator<Item = T>) -> Vec<String> {
    let mut items: Vec<_> = items.into_iter().map(|s| s.as_ref().to_owned()).collect();
    items.sort();
    items
}

#[tokio::test]
async fn a_restricted_server_tells_everybody_only_these_fields() -> Result<()> {
    for policy in [
        AuthorizationPolicy::AdminOnly,
        AuthorizationPolicy::DocumentPermissions,
    ] {
        let server = server(|c| c.authorization.policy = policy).await?;
        let anonymous = read(&server, None).await?;
        assert_eq!(list(&anonymous.values), list(PUBLIC), "{policy:?}");
        let refusals = ["UNAUTHENTICATED", "FORBIDDEN", "NOT_FOUND"];
        let mut other = anonymous.errors.clone();
        other.retain(|_, code| !refusals.contains(&code.as_str()));
        assert_eq!(list(other.keys()), OTHER_ERRORS);

        // The query above names a parent that is hidden.
        let defaults = "{createDefaults{signaturePolicy}}";
        let defaults = ask(&server.server, "/r", defaults, None).await?;
        let policy_of = &defaults["data"]["createDefaults"]["signaturePolicy"];
        assert!(policy_of.is_string(), "{defaults}");

        // The same queries do return the document to somebody who may read it.
        let admin = read(&server, Some(&server.admin)).await?;
        for field in [
            "r.document.document.name",
            "r.documentOperations.items.action.input.name",
            "sprint.Sprint.document.document.name",
            "sprint.Sprint.documents.items.name",
            "auth.documentProtection.protected",
        ] {
            assert!(admin.values.contains(field), "{field}");
        }
        let unused = anonymous.empty.intersection(&admin.empty);
        // Only DOCUMENT_PERMISSIONS stores a grant for the creator.
        let unused = unused.filter(|query| {
            policy == AuthorizationPolicy::DocumentPermissions
                || *query != "auth.userDocumentPermissions"
        });
        assert_eq!(list(unused), UNUSED);
        server.server.stop().await?;
    }
    Ok(())
}

/// The status of a GET request without a token.
async fn status(server: &Server, path: &str) -> Result<u16> {
    let url = format!("{}{path}", server.server.url());
    Ok(reqwest::get(url).await?.status().as_u16())
}

#[tokio::test]
async fn the_other_addresses_of_a_restricted_server() -> Result<()> {
    // The pages have no data. Those with a graph name ask it from the browser.
    let pages = [
        "/",
        "/explorer",
        "/explorer/r",
        "/explorer/assets/v1/react.js",
        "/health",
        "/ready",
        "/admin",
        "/admin.css",
        "/admin.js",
    ];
    for required in [false, true] {
        let server = server(|c| {
            c.authorization.policy = AuthorizationPolicy::AdminOnly;
            c.authorization.require_authenticated_caller = required;
        })
        .await?;
        for path in pages {
            assert_eq!(status(&server, path).await?, 200, "{path}");
        }
        let closed = if required { 401 } else { 200 };
        for path in [
            "/graphql?query=%7B__typename%7D",
            "/graphql/r/schema.graphql",
            "/graphql/sprint/schema.graphql",
        ] {
            assert_eq!(status(&server, path).await?, closed, "{path}");
        }
        for path in ["/metrics", "/operations"] {
            assert_eq!(status(&server, path).await?, 403, "{path}");
        }
        // MCP answers GET with 405. Its tools show nothing more than GraphQL.
        assert_eq!(
            status(&server, "/mcp").await?,
            if required { 401 } else { 405 }
        );
        let calls = [
            ("getDrives", json!({})),
            ("getDocument", json!({"documentId":server.document})),
            ("getDocument", json!({"documentId":"unknown"})),
            ("getDocuments", json!({"parentId":server.document})),
            ("getDrive", json!({"driveId":server.document})),
            ("createDocument", json!({"documentType":"lab/sprint"})),
            (
                "addActions",
                json!({"documentId":server.document,"actions":[{"type":"SET_NAME","input":{"name":"x"}}]}),
            ),
            ("deleteDocument", json!({"documentId":server.document})),
        ];
        for (name, arguments) in calls {
            let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":name,"arguments":arguments}});
            let answer = Client::new()
                .post(format!("{}/mcp", server.server.url()))
                .header("accept", "application/json, text/event-stream")
                .json(&body)
                .send()
                .await?;
            assert_eq!(answer.status().as_u16(), if required { 401 } else { 200 });
            let answer: Value = answer.json().await?;
            assert!(!answer.to_string().contains("confidential"), "{answer}");
            if required {
                assert_eq!(answer["error"]["code"], -32000, "{answer}");
                assert!(answer["id"].is_null() && answer["result"].is_null());
            } else if name == "getDrives" {
                assert_eq!(
                    answer["result"]["structuredContent"],
                    json!({"drives":[]}),
                    "{answer}"
                );
            } else {
                assert_eq!(answer["result"]["isError"], true, "{name}: {answer}");
            }
        }
        // A file of a private document, and one of an unknown document.
        for document in [server.document.as_str(), "unknown"] {
            let file = format!("/attachments/{}?documentId={document}", "0".repeat(64));
            let expected = if required { 401 } else { 404 };
            assert_eq!(status(&server, &file).await?, expected, "{document}");
        }
        // The same answer as for a drive that does not exist.
        let drive = status(&server, "/d/confidential").await?;
        assert_eq!(drive, if required { 401 } else { 404 });
        assert_eq!(drive, status(&server, "/d/unknown").await?);
        if required {
            for route in server.server.app.api.routes() {
                let route = format!("/{route}");
                let answer = ask(&server.server, &route, "{__typename}", None).await?;
                assert_eq!(
                    answer,
                    json!({"error":"Authentication required"}),
                    "{route}"
                );
            }
        }
        server.server.stop().await?;
    }
    Ok(())
}
