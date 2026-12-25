//! The environment of the packaged service. The Powerhouse shell turns the
//! `settings.json` of the person into variables, and the service reads the
//! same names as the server. What the publisher of the app fixed stays fixed.
use anyhow::Result;
use ph_switchboard::Config;
use serde_json::Value;
use std::path::Path;

pub type Read<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);

const FIXED: &[(&[&str], &str)] = &[
    (
        &["PORT", "PH_SWITCHBOARD_PORT"],
        "the pages keep their data by address, so the port of the app is fixed",
    ),
    (
        &[
            "PH_SWITCHBOARD_HOST",
            "PH_ALLOW_PUBLIC_OPEN",
            "PH_METRICS_ADDRESS",
            "PH_SWITCHBOARD_PUBLIC_URL",
            "PUBLIC_URL",
            "RENDER_EXTERNAL_URL",
            "HEROKU_APP_DEFAULT_DOMAIN_NAME",
            "PH_SWITCHBOARD_ORIGINS",
            "PH_SWITCHBOARD_ALLOWED_HOSTS",
            "BASE_PATH",
        ],
        "the app serves only its own window on this computer",
    ),
    (
        &[
            "PH_REACTOR_DATABASE_URL",
            "PH_SWITCHBOARD_DATABASE_URL",
            "DATABASE_URL",
            "PH_ATTACHMENT_STORAGE",
        ],
        "the app keeps its data in its own folder",
    ),
    (
        &[
            "PH_CONNECT_BUNDLE",
            "PH_CONNECT_SHA256",
            "PH_CONNECT_CONFIG_JSON",
            "PH_CONNECT_CONTENT_SECURITY_POLICY",
        ],
        "the app contains its own site",
    ),
    (
        &[
            "ACCESS",
            "ACCESS_GATE_GRACE_MS",
            "ADMINS",
            "AUTH_ENABLED",
            "CREDENTIAL_VERIFICATION_CACHE_TTL_MS",
            "DEFAULT_PROTECTION",
            "DOCUMENT_PERMISSIONS_ENABLED",
            "INSPECTION_ADMIN_ENABLED",
            "PH_GATE_CACHE_ENTRIES",
            "PH_RENOWN_CACHE_ENTRIES",
            "PH_RENOWN_CACHE_TTL_MS",
            "PH_RENOWN_SWITCHBOARD_URL",
            "PH_RENOWN_URL",
            "PH_SWITCHBOARD_ADMINS",
            "PH_SWITCHBOARD_AUTH_POLICY",
            "PH_TOKEN_MAX_SECONDS",
            "RENOWN_SOURCE",
            "RENOWN_URL",
            "REQUIRE_AUTHENTICATED_CALLER",
            "REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS",
            "RESOLVE_CALLER_IDENTITY",
            "SKIP_CREDENTIAL_VERIFICATION",
            "SWITCHBOARD_URL",
            "VETRA_APP_ID",
            "VETRA_GATE_URL",
        ],
        "the app and its sign-in decide who can use the documents",
    ),
    (
        &[
            "CREATE_SIGNATURE_POLICY",
            "REACTOR_AUTH_CONDITIONS",
            "REACTOR_AUTH_ENFORCEMENT",
            "REACTOR_AUTH_GROUPS",
            "REACTOR_DOCUMENT_DECISIONS",
            "REACTOR_UNDO_V3",
            "REACTOR_UNSUPPORTED_STORED_DOCUMENTS",
        ],
        "the site and the documents of the app use the rules of the build",
    ),
];
/// The sign-in page of the shell gives these to [`crate::Gate`].
const SIGN_IN: [&str; 4] = ["ADMINS", "RENOWN_SOURCE", "RENOWN_URL", "SWITCHBOARD_URL"];

/// Entries of `settings.json` that tune the TypeScript service, with the
/// variable that the shell makes of each.
const UNUSED: &[(&str, &str, &str)] = &[
    (
        "memory.mainMb",
        "NODE_OPTIONS",
        "the service is not a Node program and has no such limit",
    ),
    (
        "memory.pgliteWorkerMb",
        "PH_PGLITE_WORKER_MEMORY_MB",
        "the service stores documents in SQLite",
    ),
    (
        "concurrency.workflowRuns",
        "PH_WORKFLOWS_RUN_CONCURRENCY",
        "set the variable PH_WORKFLOWS_RUNS_IN_FLIGHT instead",
    ),
    (
        "registryUrl",
        "PH_REGISTRY_URL",
        "the app contains its packages",
    ),
    (
        "telemetry.diagnostics",
        "PH_TELEMETRY",
        "the service writes no diagnostics files",
    ),
];

/// Apply the environment of the server to the settings of an installed app.
/// `settings` is the file of the person. Returns a notice for each setting
/// that has no effect.
pub fn apply(
    config: &mut Config,
    settings: Option<&Path>,
    signed_in: bool,
    read: Read<'_>,
) -> Result<Vec<String>> {
    let mut notices = vec![];
    for (names, reason) in FIXED {
        for name in *names {
            if read(name).is_some() && !(signed_in && SIGN_IN.contains(name)) {
                notices.push(format!("{name} has no effect in this app: {reason}"));
            }
        }
    }
    // The shell already refused a file that it cannot read.
    let chosen: Value = settings
        .and_then(|path| std::fs::read(path).ok())
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    for (name, _, reason) in UNUSED {
        if chosen
            .pointer(&format!("/{}", name.replace('.', "/")))
            .is_some_and(|value| !value.is_null())
        {
            notices.push(format!(
                "{name} in settings.json has no effect in this app: {reason}"
            ));
        }
    }
    let fixed = config.clone();
    let unknown = config.environment_notices(|name| {
        let hidden = FIXED.iter().any(|(names, _)| names.contains(&name))
            || UNUSED.iter().any(|(_, variable, _)| *variable == name)
            // The shell sets it in each app, whatever the person chose.
            || name == "PH_MEMORY_TELEMETRY";
        if hidden { None } else { read(name) }
    })?;
    notices.extend(unknown);
    // The names above give the notices and keep a stray value from stopping
    // the app. This keeps the promise for a name that is missing there.
    config.authorization = fixed.authorization;
    config.extension_database = fixed.extension_database;
    config.extension_databases = fixed.extension_databases;
    config.attachments.bucket = fixed.attachments.bucket;
    config.attachments.s3 = fixed.attachments.s3;
    config.attachments.directory = fixed.attachments.directory;
    config.node.data_dir = fixed.node.data_dir;
    config.node.memory = fixed.node.memory;
    config.node.postgres_env = fixed.node.postgres_env;
    config.node.protocol = fixed.node.protocol;
    config.node.renown = fixed.node.renown;
    let server = &mut config.server;
    server.host = fixed.server.host;
    server.port = fixed.server.port;
    server.prefix = fixed.server.prefix;
    server.connect = fixed.server.connect;
    server.public_url = fixed.server.public_url;
    server.origins = fixed.server.origins;
    server.allowed_hosts = fixed.server.allowed_hosts;
    server.allow_public_open = fixed.server.allow_public_open;
    server.metrics_address = fixed.server.metrics_address;
    server.inspection_admin = fixed.server.inspection_admin;

    if config.workflow_runtime == Some(false) {
        // The person turned automations off. The server would refuse to start
        // with workflows that nothing can run.
        config.workflows.clear();
        config.workflow_oauth = None;
    }
    // The shell sets these unless the person turned error reports on.
    if ["PH_NO_TELEMETRY", "DO_NOT_TRACK"]
        .iter()
        .any(|name| read(name).is_some_and(|value| value != "0"))
    {
        config.error_reports = None;
    }
    Ok(notices)
}
