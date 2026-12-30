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
        ph_switchboard::SERVER_KEYS,
        "the app has keys and tokens of its own",
    ),
    (
        &["PH_NO_DOTENV", "PH_SWITCHBOARD_CONFIG"],
        "the app contains its own settings",
    ),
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
            "PH_SYNC_URL",
            "PH_PLATFORM",
            "PH_CONNECTION_SECONDS",
        ],
        "the app serves only its own window on this computer",
    ),
    (
        &[
            "PH_REACTOR_DATABASE_URL",
            "PH_SWITCHBOARD_DATABASE_URL",
            "DATABASE_URL",
            "PH_ATTACHMENT_STORAGE",
            "PH_ATTACHMENT_S3_BUCKET",
            "PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS",
            "PH_ATTACHMENT_S3_ENDPOINT",
            "PH_ATTACHMENT_S3_FORCE_PATH_STYLE",
            "PH_ATTACHMENT_S3_REGION",
            "PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS",
            "S3_ATTACHMENT_PREFIX",
            "PH_ALLOW_TYPESCRIPT_DATABASE",
            "PH_HYPERCORE_ROOT",
            "PH_IDENTITY_STORE",
            "REACTOR_DB_ACQUIRE_TIMEOUT_MS",
            "REACTOR_DB_POOL_SIZE_HOST",
        ],
        "the app keeps its data in its own folder",
    ),
    (
        &["PH_INSTANCES", "PH_ROLE", "PH_LEASE_WAIT_MS"],
        "the app is the only server of its data",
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
    config.node.allow_typescript_database = fixed.node.allow_typescript_database;
    config.node.data_dir = fixed.node.data_dir;
    config.node.identity_store = fixed.node.identity_store;
    config.node.instances = fixed.node.instances;
    config.node.memory = fixed.node.memory;
    config.node.postgres_acquire_timeout_ms = fixed.node.postgres_acquire_timeout_ms;
    config.node.postgres_connections = fixed.node.postgres_connections;
    config.node.postgres_env = fixed.node.postgres_env;
    config.node.protocol = fixed.node.protocol;
    config.node.renown = fixed.node.renown;
    config.node.role = fixed.node.role;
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
    server.lease_wait_ms = fixed.server.lease_wait_ms;
    server.sync_url = fixed.server.sync_url;
    server.limits.platform = fixed.server.limits.platform;
    server.limits.connection_seconds = fixed.server.limits.connection_seconds;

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

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context as _;
    use std::collections::BTreeSet;

    /// What a person may set for an installed app. Anything about the place of
    /// the data, who can reach it, or other servers belongs in [`FIXED`].
    const OPEN: &[&str] = &[
        // How much the service may use, and how long it keeps it.
        "MAX_SKIP_THRESHOLD",
        "PH_CHANNEL_CACHE_MINUTES",
        "PH_CHANNEL_RETENTION_DAYS",
        "PH_JOB_RETENTION_DAYS",
        "PH_KEYFRAMES",
        "PH_RECORD_CACHE_MB",
        "PH_STATE_CACHE_MB",
        "REACTOR_PROJECTION_WORKER",
        "REACTOR_WORKERS",
        // Files.
        "ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS",
        "PH_ATTACHMENT_ACCOUNT_MAX_BYTES",
        "PH_ATTACHMENT_ANONYMOUS_MAX_BYTES",
        "PH_ATTACHMENT_MAX_BYTES",
        "PH_ATTACHMENT_MAX_OPEN_RESERVATIONS",
        "PH_ATTACHMENT_TOTAL_MAX_BYTES",
        "PH_ATTACHMENT_UNUSED_DAYS",
        "PH_ATTACHMENT_UPLOAD_MEMORY_MB",
        // Packages and models.
        "PH_EXTENSION_CALL_SECONDS",
        "PH_EXTENSION_IDLE_SECONDS",
        "PH_EXTENSION_MAX_MESSAGE_BYTES",
        "PH_EXTENSION_PROCESSOR_SECONDS",
        "PH_EXTENSION_WORKER_MEMORY_MB",
        "PH_MODEL_CALL_SECONDS",
        "PH_MODEL_MAX_MESSAGE_BYTES",
        "PH_MODEL_WORKER_MEMORY_MB",
        "PH_STRICT_EXTENSIONS",
        // Workflows.
        "PH_WORKFLOWS_DOCUMENTS",
        "PH_WORKFLOWS_EGRESS_ALLOW_ADDRESSES",
        "PH_WORKFLOWS_ENABLED",
        "PH_WORKFLOWS_MAX_QUEUED_FIRINGS",
        "PH_WORKFLOWS_PIECE_MAX_FILE_BYTES",
        "PH_WORKFLOWS_POLL_INTERVAL_MS",
        "PH_WORKFLOWS_RUNS_IN_FLIGHT",
        "PH_WORKFLOWS_RUN_RETENTION_DAYS",
        "PH_WORKFLOWS_WEBHOOK_RECONCILE_MS",
        "PH_WORKFLOWS_WEBHOOK_TIMEOUT_MS",
        "PH_WORKFLOWS_WORKER_MAX_REQUESTS",
        "PH_WORKFLOWS_WORKER_MEMORY_MB",
        // Parts of the API that follow the permissions of the app.
        "DOCUMENT_MODEL_SUBGRAPHS_ENABLED",
        "INSPECTION_ENABLED",
        "MCP_ENABLED",
        "PH_ANALYTICS_ENABLED",
        "PH_INSPECTION_CALLS_PER_MINUTE",
        "PH_MCP_ALLOW_WRITES",
        // Erasure needs an administrator and a secret. Without them the app
        // does not start, because a person who asked for it must not believe
        // that it is on.
        "PH_PRIVACY_DEADLINE_DAYS",
        "PH_PRIVACY_DEPLOYMENT_SECRET",
        "PH_PRIVACY_ENABLED",
        "PH_PRIVACY_INTERVAL_MS",
        "PH_PRIVACY_MARKER_GRACE_DAYS",
        "PH_PRIVACY_PURGE_TIMEOUT_MINUTES",
        // Only for a part that the publisher chose: files in S3, a license, or
        // a package with a database.
        "PGDATABASE",
        "PGHOST",
        "PGPASSWORD",
        "PGPORT",
        "PGSSLMODE",
        "PGUSER",
        "PH_ATTACHMENT_S3_ACCESS_KEY_ID",
        "PH_ATTACHMENT_S3_SECRET_ACCESS_KEY",
        "VETRA_GATE_TOKEN",
        // The log.
        "LOG_LEVEL",
        "RUST_LOG",
        // Where reports go, and what they say about this computer.
        "NODE_ENV",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_METRIC_EXPORT_INTERVAL",
        "OTEL_RESOURCE_ATTRIBUTES",
        "OTEL_SDK_DISABLED",
        "OTEL_SERVICE_NAME",
        "PH_OTEL_ENDPOINT",
        "SENTRY_DSN",
        "SENTRY_ENV",
        "SENTRY_RELEASE",
        "TEMPO_ENDPOINT",
        "TENANT_ID",
        // The shell itself sets this folder in each app.
        "PH_USER_DATA_DIR",
    ];

    #[test]
    fn each_variable_of_the_server_is_fixed_or_open() -> Result<()> {
        // `the_reference_has_every_variable` of the server keeps these tables
        // complete, also with names that no setting has.
        let page = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/settings.md");
        let page = std::fs::read_to_string(page)?;
        let start = page.split_once("\n## Environment variables");
        let (tables, _) = start
            .and_then(|(_, rest)| rest.split_once("\n## "))
            .context("the variables of the server")?;
        let names: BTreeSet<&str> = tables
            .lines()
            .filter(|line| line.starts_with("| `"))
            .filter_map(|line| line.split('|').nth(1))
            .flat_map(|names| names.split('`').skip(1).step_by(2))
            .collect();
        for name in ["PH_INSTANCES", "PH_WORKFLOWS_SECRETS_MASTER_KEY"] {
            assert!(names.contains(name), "{name} is not in the tables");
        }
        let fixed = |name: &str| FIXED.iter().any(|(names, _)| names.contains(&name));
        let mut unknown = vec![];
        for name in &names {
            // It says so itself about a variable that only TypeScript has.
            let ignored = Config::default()
                .environment_notices(|other| (other == *name).then(|| "x".into()))
                .is_ok_and(|notices| {
                    let notice = format!("{name} has no effect on this server");
                    notices.iter().any(|found| found.starts_with(&notice))
                });
            if !(fixed(name) || ignored || OPEN.contains(name)) {
                unknown.push(name);
            }
        }
        assert!(
            unknown.is_empty(),
            "decide for an installed app, and add these to FIXED or OPEN: {unknown:?}"
        );
        let decided = FIXED.iter().flat_map(|(names, _)| *names).chain(OPEN);
        let gone: Vec<_> = decided.filter(|name| !names.contains(**name)).collect();
        assert!(gone.is_empty(), "the server has no variable {gone:?}");
        let both: Vec<_> = OPEN.iter().filter(|name| fixed(name)).collect();
        assert!(both.is_empty(), "these are fixed: {both:?}");
        Ok(())
    }

    #[test]
    fn a_fixed_variable_changes_nothing() -> Result<()> {
        let mut config = Config::default();
        let before = serde_json::to_value(&config)?;
        let set = [
            ("PH_INSTANCES", "many"),
            ("PH_ROLE", "requests"),
            ("PH_IDENTITY_STORE", "store"),
            ("PH_LEASE_WAIT_MS", "60000"),
            ("PH_ALLOW_TYPESCRIPT_DATABASE", "true"),
            ("REACTOR_DB_POOL_SIZE_HOST", "3"),
            ("REACTOR_DB_ACQUIRE_TIMEOUT_MS", "7"),
            ("PH_SYNC_URL", "https://sync.example.org"),
            ("PH_PLATFORM", "vercel"),
            ("PH_CONNECTION_SECONDS", "9"),
        ];
        let notices = apply(&mut config, None, false, &|name| {
            let found = set.iter().find(|(key, _)| *key == name)?;
            Some(found.1.to_owned())
        })?;
        assert_eq!(serde_json::to_value(&config)?, before);
        for (name, _) in set {
            let found = notices.iter().find(|notice| notice.starts_with(name));
            let notice = found.with_context(|| format!("no notice for {name}"))?;
            assert!(notice.contains("has no effect in this app"), "{notice}");
        }
        assert_eq!(notices.len(), set.len());
        Ok(())
    }
}
