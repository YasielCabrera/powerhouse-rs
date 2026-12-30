//! Map the public Switchboard environment onto the same typed settings
//! used by files and builders. Never serialize provider or gate credentials.
use super::{
    AccessMode, AuthorizationPolicy as Policy, Config, check_origin, platform::check_address,
    with_scheme,
};
use crate::provision::is_postgres;
use anyhow::{Context, Result, ensure};

type Read<'a> = &'a dyn Fn(&str) -> Option<String>;

fn boolean(read: Read<'_>, name: &str) -> Result<Option<bool>> {
    read(name)
        .map(|s| {
            s.parse()
                .with_context(|| format!("{name} must be true or false"))
        })
        .transpose()
}

/// TypeScript settings that name something this server does not have. Report
/// each one that is set, so a moved deployment never loses a choice silently.
pub(super) const IGNORED: &[(&[&str], &str)] = &[
    (
        &["PH_CONNECT_BASE_PATH"],
        "the base path of a Connect site is fixed when the site is built. Set connect.app.basePath in its powerhouse.config.json",
    ),
    (
        &[
            "DYNAMIC_MODEL_LOADING",
            "PH_PACKAGES",
            "PH_REGISTRY_PACKAGES",
        ],
        "this server never downloads packages. Run `ph-rs package add NAME --at-start` on this machine for each package, before the start",
    ),
    (
        &["PH_REGISTRY_URL"],
        "this server never downloads packages. Only the package commands of `ph-rs` read it",
    ),
    (&["PH_DEFAULT_DRIVE_TYPE"], "declare drives in node.drives"),
    (
        &[
            "GATEWAY_ADAPTER",
            "PH_HOST_VALIDATION",
            "REACTOR_LEGACY_PROCESSOR_IDS",
            "FEATURE_PLUGIN_HOST_ENABLED",
            "FEATURE_UNIFORM_RUNNERS_ENABLED",
        ],
        "it configures a TypeScript component",
    ),
    (
        &[
            "DOCUMENT_PERMISSION_CACHE_TTL_MS",
            "WS_CREDENTIAL_RECHECK_INTERVAL_MS",
        ],
        "permissions are not cached, and open subscriptions are checked every second",
    ),
    (
        &[
            "REACTOR_DB_POOL_SIZE_WORKER",
            "REACTOR_DB_POOL_SIZE_PROJECTION",
        ],
        "one pool serves every worker. Size it with REACTOR_DB_POOL_SIZE_HOST",
    ),
    (
        &["PH_CATCH_UP_PRIORITY"],
        "catch-up work shares the execution pool. Size it with REACTOR_WORKERS",
    ),
    (
        &[
            "PH_WORKFLOWS_RUN_CONCURRENCY",
            "PH_WORKFLOWS_RUN_QUEUE_DEPTH",
            "PH_WORKFLOWS_TRIGGER_SLOTS",
            "PH_WORKFLOWS_ADMIT_MAX_ELU",
            "PH_WORKFLOWS_WORKER_MIN",
        ],
        "a piece has a worker for each call that runs. Limit runs with PH_WORKFLOWS_RUNS_IN_FLIGHT",
    ),
    (
        &["PH_WORKFLOWS_SINGLETON_OWNER"],
        "servers that share a store run each background work on one of them. See `node.instances`",
    ),
    (
        &[
            "PH_WORKFLOWS_HOST_CALL_TIMEOUT_MS",
            "PH_WORKFLOWS_ATTACHMENT_CACHE_BYTES",
            "PH_WORKFLOWS_PIECE_INSTALL_TIMEOUT_MS",
            "PH_WORKFLOWS_WORKER_COMPILE_CACHE",
            "PH_WORKFLOWS_WORKER_CPU_PROF_DIR",
        ],
        "it tunes the TypeScript workflow runtime. workflowLimits holds the limits of this one",
    ),
    (
        &[
            "PH_TELEMETRY",
            "PH_TELEMETRY_DIR",
            "PH_PROCESSOR_TIMING",
            "PH_PROCESSOR_TIMING_WINDOW_MS",
            "PH_PROCESSOR_TIMING_LOG_MS",
            "PH_PROCESSOR_SLOW_BATCH_MS",
            "PH_MEMORY_TELEMETRY",
            "PH_MEMORY_TELEMETRY_CONSOLE",
            "PH_MEMORY_TELEMETRY_CONSOLE_INTERVAL_MS",
            "PH_MEMORY_TELEMETRY_FILE",
            "PH_MEMORY_TELEMETRY_FILE_KEEP",
            "PH_MEMORY_TELEMETRY_FILE_MAX_MB",
            "PH_MEMORY_TELEMETRY_INTERVAL_MS",
            "PH_MEMORY_TELEMETRY_OUTPUT",
            "PH_MEMORY_TELEMETRY_RING",
            "PH_MEMORY_TELEMETRY_WINDOW_MIN",
            "PH_MEMORY_TELEMETRY_WORKERS",
            "PH_HEAP_SNAPSHOT_DIR",
        ],
        "use /metrics or PH_OTEL_ENDPOINT",
    ),
    (
        &["SENTRY_TRACES_SAMPLE_RATE", "SENTRY_TRACING_ENABLED"],
        "SENTRY_DSN reports errors only. TEMPO_ENDPOINT or PH_OTEL_ENDPOINT exports traces",
    ),
    (
        &["ENABLE_TRACING"],
        "TEMPO_ENDPOINT or PH_OTEL_ENDPOINT alone turns traces on",
    ),
    (
        &["OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG"],
        "set telemetry.sampleRatio in the --config file",
    ),
    (
        &[
            "PYROSCOPE_APPLICATION_NAME",
            "PYROSCOPE_HEAP_ENABLED",
            "PYROSCOPE_PASSWORD",
            "PYROSCOPE_SERVER_ADDRESS",
            "PYROSCOPE_USER",
            "PYROSCOPE_WALL_ENABLED",
        ],
        "this server has no profiler of its own. Attach an external one",
    ),
    (
        &["SKIP_DB_MIGRATIONS"],
        "database migrations always run at startup",
    ),
    (
        &["ADMIN_USERS"],
        "it does not make anyone an administrator. Use ADMINS",
    ),
    (
        &["ALLOW_INSECURE_SKIP_CREDENTIAL_VERIFICATION"],
        "credentials are always verified. For development, approve your own identity with `ph-rs identity grant`",
    ),
    (
        &["PH_SECRETS_MASTER_KEY"],
        "PH_WORKFLOWS_SECRETS_MASTER_KEY replaces it",
    ),
    (
        &[
            "PH_PGLITE_IN_MEMORY",
            "PH_PGLITE_FSYNC",
            "PH_PGLITE_WORKERS",
            "PH_PGLITE_WORKER_MEMORY_MB",
            "PH_PGLITE_VACUUM_FULL",
            "PH_PGLITE_VACUUM_FULL_ABOVE_MB",
            "PH_PGLITE_VACUUM_FULL_MAX_DEFER_MS",
            "PH_PGLITE_VACUUM_FULL_QUIET_MS",
            "PGLITE_FLUSH_INTERVAL_MS",
            "PH_MIGRATE_PGLITE",
            "PH_FORCE_PG_VERSION",
        ],
        "this server stores documents in SQLite. PGlite only has the tables of packages, without settings",
    ),
];

/// The TypeScript name for the database of the tables of packages.
const PACKAGE_DATABASE: &str = "DATABASE_URL";

pub(super) fn ignored(read: Read<'_>) -> Vec<(&'static str, &'static str)> {
    let mut found = vec![];
    for (names, advice) in IGNORED {
        for name in *names {
            if read(name).is_some() {
                found.push((*name, *advice));
            }
        }
    }
    if read(PACKAGE_DATABASE).is_some_and(|url| !is_postgres(&url)) {
        found.push((
            PACKAGE_DATABASE,
            "only a PostgreSQL URL works here. The tables of packages stay below node.dataDir",
        ));
    }
    // Rust always follows document policy for attachment reads.
    if read("ATTACHMENT_READS_FOLLOW_DOCUMENT_POLICY").is_some_and(|v| v != "true") {
        found.push((
            "ATTACHMENT_READS_FOLLOW_DOCUMENT_POLICY",
            "attachment reads always follow the policy of a document that references them",
        ));
    }
    found
}

/// `RENOWN_SOURCE` chooses who vouches for credentials. The other two names
/// only say where that source lives.
///
/// `hosted` is true when this server has a directory of its own. That is what
/// `self` asks for, but the directory also needs its accounts, which no
/// TypeScript setting has.
pub(super) fn renown(read: Read<'_>, hosted: bool) -> Result<(Option<String>, Option<String>)> {
    const GUIDE: &str =
        "Read \"Move the credential checks of a TypeScript server\" in docs/operations.md";
    let source = read("RENOWN_SOURCE").map(|s| s.trim().to_owned());
    let url = |name: &str| {
        read(name)
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    };
    match source.as_deref().unwrap_or("remote") {
        // With both addresses the TypeScript server asks the Switchboard.
        "" | "remote" => match url("SWITCHBOARD_URL") {
            Some(graphql) => Ok((None, Some(graphql))),
            None => Ok((url("RENOWN_URL"), None)),
        },
        "self" if hosted => Ok((None, None)),
        "self" => anyhow::bail!(
            "RENOWN_SOURCE=self, or auth.renown.source in powerhouse.config.json, needs node.renownDirectory with the accounts that may sign in. {GUIDE}"
        ),
        "kept" => anyhow::bail!(
            "RENOWN_SOURCE=kept, or auth.renown.source in powerhouse.config.json, is not supported. Remove it, and approve each credential with `ph-rs identity grant`. {GUIDE}"
        ),
        other => anyhow::bail!(
            "RENOWN_SOURCE={other}, or auth.renown.source in powerhouse.config.json, is not a source. A TypeScript server ignores this value and asks the remote Renown service. Use remote for that. To host credentials on this server, use self with node.renownDirectory. {GUIDE}"
        ),
    }
}

/// A list with commas between its items.
pub(super) fn items(list: &str) -> Vec<String> {
    let items = list.split(',').map(str::trim);
    items.filter(|v| !v.is_empty()).map(str::to_owned).collect()
}

pub(super) fn positive(read: Read<'_>, name: &str) -> Result<Option<u64>> {
    read(name)
        .map(|raw| {
            raw.trim()
                .parse()
                .ok()
                .filter(|n| *n > 0)
                .with_context(|| format!("{name} must be a positive integer"))
        })
        .transpose()
}

fn workflow_limits(limits: &mut ph_workflow::Limits, read: Read<'_>) -> Result<()> {
    for (name, field) in [
        ("PH_WORKFLOWS_RUNS_IN_FLIGHT", &mut limits.max_parallel),
        (
            "PH_WORKFLOWS_MAX_QUEUED_FIRINGS",
            &mut limits.max_queued_per_workflow,
        ),
        ("PH_WORKFLOWS_PIECE_MAX_FILE_BYTES", &mut limits.file_bytes),
    ] {
        if let Some(count) = positive(read, name)? {
            *field = count.try_into()?;
        }
    }
    for (name, field) in [
        ("PH_WORKFLOWS_POLL_INTERVAL_MS", &mut limits.poll_interval),
        (
            "PH_WORKFLOWS_WEBHOOK_RECONCILE_MS",
            &mut limits.webhook_reconcile,
        ),
        (
            "PH_WORKFLOWS_WEBHOOK_TIMEOUT_MS",
            &mut limits.webhook_timeout,
        ),
    ] {
        if let Some(ms) = positive(read, name)? {
            *field = std::time::Duration::from_millis(ms);
        }
    }
    if let Some(mb) = positive(read, "PH_WORKFLOWS_WORKER_MEMORY_MB")? {
        limits.worker_memory_mb = Some(mb.try_into()?);
    }
    if let Some(count) = positive(read, "PH_WORKFLOWS_WORKER_MAX_REQUESTS")? {
        limits.worker_max_requests = count.try_into()?;
    }
    if let Some(list) = read("PH_WORKFLOWS_EGRESS_ALLOW_ADDRESSES") {
        limits.allow_addresses = items(&list);
    }
    if let Some(days) = read("PH_WORKFLOWS_RUN_RETENTION_DAYS") {
        limits.retention_days = match days.trim().to_ascii_lowercase().as_str() {
            "0" | "off" | "never" | "false" | "none" => None,
            _ => positive(read, "PH_WORKFLOWS_RUN_RETENTION_DAYS")?
                .map(u32::try_from)
                .transpose()?,
        };
    }
    Ok(())
}

fn extension_limits(limits: &mut crate::ExtensionLimits, read: Read<'_>) -> Result<()> {
    for (name, field) in [
        ("PH_EXTENSION_CALL_SECONDS", &mut limits.call_seconds),
        (
            "PH_EXTENSION_PROCESSOR_SECONDS",
            &mut limits.processor_seconds,
        ),
    ] {
        *field = positive(read, name)?.or(*field);
    }
    if let Some(mb) = positive(read, "PH_EXTENSION_WORKER_MEMORY_MB")? {
        limits.worker_memory_mb = Some(mb.try_into()?);
    }
    if let Some(bytes) = positive(read, "PH_EXTENSION_MAX_MESSAGE_BYTES")? {
        limits.max_message_bytes = Some(bytes.try_into()?);
    }
    if let Some(seconds) = read("PH_EXTENSION_IDLE_SECONDS") {
        let seconds = seconds.trim().parse();
        limits.idle_seconds =
            Some(seconds.context("PH_EXTENSION_IDLE_SECONDS needs a number of seconds")?);
    }
    Ok(())
}

/// `key=value,key=value` with percent-encoded values, as OpenTelemetry has it.
fn attributes(text: &str) -> Result<Vec<(String, String)>> {
    let pairs = text.split(',').map(str::trim).filter(|s| !s.is_empty());
    pairs
        .map(|pair| {
            let (key, value) = pair
                .split_once('=')
                .filter(|(key, _)| !key.trim().is_empty())
                .context("OTEL_RESOURCE_ATTRIBUTES must be a list such as key=value,key=value")?;
            let value = percent_encoding::percent_decode_str(value.trim()).decode_utf8()?;
            Ok((key.trim().to_owned(), value.into_owned()))
        })
        .collect()
}

fn model_limits(limits: &mut ph_runtime::ModelLimits, read: Read<'_>) -> Result<()> {
    if let Some(seconds) = positive(read, "PH_MODEL_CALL_SECONDS")? {
        limits.call_seconds = Some(seconds);
    }
    if let Some(mb) = positive(read, "PH_MODEL_WORKER_MEMORY_MB")? {
        limits.worker_memory_mb = Some(mb.try_into()?);
    }
    if let Some(bytes) = positive(read, "PH_MODEL_MAX_MESSAGE_BYTES")? {
        limits.max_message_bytes = Some(bytes.try_into()?);
    }
    Ok(())
}

pub(super) fn apply(config: &mut Config, read: Read<'_>, notices: &mut Vec<String>) -> Result<()> {
    // The name before PH_WORKFLOWS_SECRETS_MASTER_KEY. Without this check the
    // server would encrypt secrets with a key that the operator did not choose.
    ensure!(
        read("PH_SECRETS_MASTER_KEY").is_none()
            || read("PH_WORKFLOWS_SECRETS_MASTER_KEY").is_some(),
        "PH_SECRETS_MASTER_KEY is no longer read. Rename it to PH_WORKFLOWS_SECRETS_MASTER_KEY"
    );
    if let Some(count) = positive(read, "REACTOR_DB_POOL_SIZE_HOST")? {
        config.node.postgres_connections = Some(count.try_into()?);
    }
    if let Some(ms) = positive(read, "REACTOR_DB_ACQUIRE_TIMEOUT_MS")? {
        config.node.postgres_acquire_timeout_ms = Some(ms);
    }
    if let Some(ms) = read("PH_LEASE_WAIT_MS") {
        let ms = ms.trim().parse();
        config.server.lease_wait_ms =
            Some(ms.context("PH_LEASE_WAIT_MS must be a number of milliseconds, or 0")?);
    }
    if let Some(allowed) = boolean(read, "PH_ALLOW_TYPESCRIPT_DATABASE")? {
        config.node.allow_typescript_database = allowed;
    }
    if let Some(form) = read("PH_IDENTITY_STORE") {
        config.node.identity_store = form.parse().context("PH_IDENTITY_STORE is not valid")?;
    }
    if let Some(count) = read("PH_INSTANCES") {
        config.node.instances = count.parse().context("PH_INSTANCES is not valid")?;
    }
    if let Some(role) = read("PH_ROLE") {
        config.node.role = role.parse().context("PH_ROLE is not valid")?;
    }
    if let Some(limit) = positive(read, "MAX_SKIP_THRESHOLD")? {
        config.node.max_rewind = Some(limit.try_into()?);
    }
    if let Some(days) = read("PH_JOB_RETENTION_DAYS") {
        config.node.job_retention_days = days
            .trim()
            .parse()
            .context("PH_JOB_RETENTION_DAYS must be a number of days, or 0")?;
    }
    if let Some(days) = read("PH_CHANNEL_RETENTION_DAYS") {
        config.node.channel_retention_days = days
            .trim()
            .parse()
            .context("PH_CHANNEL_RETENTION_DAYS must be a number of days, or 0")?;
    }
    if let Some(minutes) = read("PH_CHANNEL_CACHE_MINUTES") {
        config.node.channel_cache_minutes = minutes
            .trim()
            .parse()
            .context("PH_CHANNEL_CACHE_MINUTES must be a number of minutes, or 0")?;
    }
    if let Some(size) = read("PH_STATE_CACHE_MB") {
        config.node.state_cache_mb = size
            .trim()
            .parse()
            .context("PH_STATE_CACHE_MB must be a number of megabytes, or 0")?;
    }
    if let Some(size) = read("PH_RECORD_CACHE_MB") {
        let size = size.trim().parse();
        let size = size.context("PH_RECORD_CACHE_MB must be a number of megabytes, or 0")?;
        config.node.record_cache_mb = Some(size);
    }
    if let Some(raw) = read("PH_KEYFRAMES") {
        config.node.keyframes =
            serde_json::from_str(&raw).context("PH_KEYFRAMES must hold keyframe settings")?;
        config.node.keyframes.validate()?;
    }
    if let Some(enabled) = boolean(read, "DOCUMENT_MODEL_SUBGRAPHS_ENABLED")? {
        config.server.model_graphs = enabled;
    }
    if let Some(enabled) = boolean(read, "INSPECTION_ENABLED")? {
        config.server.inspection = enabled;
    }
    if let Some(enabled) = boolean(read, "PH_ANALYTICS_ENABLED")? {
        config.analytics = Some(enabled);
    }
    match boolean(read, "MCP_ENABLED")? {
        Some(true) if config.mcp.is_none() => {
            notices.push("MCP_ENABLED=true has no effect, because the setting mcp turns MCP off. Remove that setting to turn it on.".into());
        }
        Some(false) => config.mcp = None,
        _ => {}
    }
    if let Some(allowed) = boolean(read, "PH_MCP_ALLOW_WRITES")? {
        match &mut config.mcp {
            Some(mcp) => mcp.allow_writes = Some(allowed),
            None if allowed => {
                notices.push("PH_MCP_ALLOW_WRITES=true has no effect, because MCP is off.".into())
            }
            None => {}
        }
    }
    if let Some(storage) = read("PH_ATTACHMENT_STORAGE") {
        let settings = &mut config.attachments;
        match storage.as_str() {
            "filesystem" => {
                settings.bucket = None;
                settings.s3 = None;
            }
            "s3" => {
                let (bucket, provider) = ph_attachments::S3Config::read(read)?;
                settings.bucket = Some(bucket);
                settings.s3 = Some(provider);
                settings.directory = None;
                let seconds = |name: &str, default: u32| -> Result<u32> {
                    let Some(s) = read(name) else {
                        return Ok(default);
                    };
                    s.parse::<u32>()
                        .ok()
                        .filter(|n| (1..=604800).contains(n) && n.to_string() == s)
                        .with_context(|| format!("{name} must be an integer in 1..604800"))
                };
                settings.reservation_ttl_seconds =
                    seconds("PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS", 900)?;
                let own = settings.download_ttl_seconds;
                let download = seconds("PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS", own)?;
                if read("ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS").is_none() {
                    settings.download_ttl_seconds = download;
                }
            }
            _ => anyhow::bail!("PH_ATTACHMENT_STORAGE must be filesystem or s3"),
        }
    }
    fn number<T: std::str::FromStr<Err: std::error::Error + Send + Sync + 'static>>(
        read: &dyn Fn(&str) -> Option<String>,
        name: &str,
        limit: &mut T,
    ) -> Result<()> {
        if let Some(value) = read(name) {
            *limit = value
                .trim()
                .parse()
                .with_context(|| format!("{name} must be a whole number"))?;
        }
        Ok(())
    }
    let a = &mut config.attachments;
    number(read, "PH_ATTACHMENT_MAX_BYTES", &mut a.max_bytes)?;
    for (name, limit) in [
        ("PH_ATTACHMENT_ACCOUNT_MAX_BYTES", &mut a.max_account_bytes),
        (
            "PH_ATTACHMENT_ANONYMOUS_MAX_BYTES",
            &mut a.max_anonymous_bytes,
        ),
        ("PH_ATTACHMENT_TOTAL_MAX_BYTES", &mut a.max_total_bytes),
    ] {
        number(read, name, limit)?;
    }
    for (name, limit) in [
        (
            "PH_ATTACHMENT_MAX_OPEN_RESERVATIONS",
            &mut a.max_open_reservations,
        ),
        ("PH_ATTACHMENT_UPLOAD_MEMORY_MB", &mut a.upload_memory_mb),
        ("PH_ATTACHMENT_UNUSED_DAYS", &mut a.unused_days),
    ] {
        number(read, name, limit)?;
    }
    let auth = &mut config.authorization;
    number(read, "PH_TOKEN_MAX_SECONDS", &mut auth.max_token_seconds)?;
    if let Some(prefix) = read("BASE_PATH") {
        config.server.prefix = prefix.trim_end_matches('/').into();
    }
    let origin = [
        "PH_SWITCHBOARD_PUBLIC_URL",
        "PUBLIC_URL",
        "RENDER_EXTERNAL_URL",
        "HEROKU_APP_DEFAULT_DOMAIN_NAME",
    ]
    .into_iter()
    .find_map(|name| Some((name, read(name)?)));
    if let Some((name, value)) = origin {
        let origin = with_scheme(&value);
        check_origin(name, &origin)?;
        config.server.public_url = Some(origin);
    }
    if let Some(value) = read("PH_SYNC_URL") {
        let address = with_scheme(&value);
        check_address("PH_SYNC_URL", &address)?;
        config.server.sync_url = Some(address);
    }
    if let Some(name) = read("PH_PLATFORM") {
        config.server.limits.platform = Some(name.parse().context("PH_PLATFORM is not valid")?);
    }
    if let Some(seconds) = positive(read, "PH_CONNECTION_SECONDS")? {
        config.server.limits.connection_seconds = Some(seconds);
    }
    for (name, list) in [
        ("PH_SWITCHBOARD_ORIGINS", &mut config.server.origins),
        (
            "PH_SWITCHBOARD_ALLOWED_HOSTS",
            &mut config.server.allowed_hosts,
        ),
    ] {
        if let Some(value) = read(name) {
            *list = items(&value);
        }
    }
    if let Some(calls) = positive(read, "PH_INSPECTION_CALLS_PER_MINUTE")? {
        config.server.inspection_calls_per_minute = calls.try_into()?;
    }
    if let Some(enabled) = boolean(read, "INSPECTION_ADMIN_ENABLED")? {
        config.server.inspection_admin = enabled;
    }
    match read("PH_WORKFLOWS_ENABLED").as_deref().map(str::trim) {
        Some("1") => config.workflow_runtime = Some(true),
        Some("0") => config.workflow_runtime = Some(false),
        _ => {
            if let Some(enabled) = boolean(read, "PH_WORKFLOWS_ENABLED")? {
                config.workflow_runtime = Some(enabled);
            }
        }
    }
    if let Some(enabled) = boolean(read, "PH_WORKFLOWS_DOCUMENTS")? {
        config.workflow_documents = enabled;
    }
    workflow_limits(&mut config.workflow_limits, read)?;
    extension_limits(&mut config.extension_limits, read)?;
    model_limits(&mut config.node.model_limits, read)?;
    if let Some(strict) = boolean(read, "PH_STRICT_EXTENSIONS")? {
        config.strict_extensions = strict;
    }
    if read(PACKAGE_DATABASE).is_some_and(|url| is_postgres(&url)) {
        config.extension_database = Some(PACKAGE_DATABASE.into());
    }
    if let Some(enabled) = boolean(read, "PH_PRIVACY_ENABLED")? {
        if enabled {
            config.privacy.get_or_insert_default();
        } else {
            config.privacy = None;
        }
    }
    if let Some(privacy) = config.privacy.as_mut() {
        let day = 86_400_000;
        for (name, field, unit) in [
            ("PH_PRIVACY_INTERVAL_MS", &mut privacy.interval_ms, 1),
            ("PH_PRIVACY_DEADLINE_DAYS", &mut privacy.deadline_ms, day),
            (
                "PH_PRIVACY_MARKER_GRACE_DAYS",
                &mut privacy.marker_grace_ms,
                day,
            ),
            (
                "PH_PRIVACY_PURGE_TIMEOUT_MINUTES",
                &mut privacy.purge_timeout_ms,
                60_000,
            ),
        ] {
            if let Some(raw) = read(name) {
                *field = raw
                    .parse::<u64>()
                    .ok()
                    .and_then(|v| v.checked_mul(unit))
                    .filter(|v| *v > 0 && *v <= i64::MAX as u64)
                    .with_context(|| format!("expected a positive {name} within the time range"))?;
            }
        }
    }
    let auth = &mut config.authorization;
    let licensed = auth.access.mode == AccessMode::Licensed;
    let explicit = read("PH_SWITCHBOARD_AUTH_POLICY")
        .map(|s| serde_json::from_value::<Policy>(s.into()))
        .transpose()?;
    let current = explicit.unwrap_or(auth.policy);
    let enabled = boolean(read, "AUTH_ENABLED")?;
    let documents = boolean(read, "DOCUMENT_PERMISSIONS_ENABLED")?;
    ensure!(
        boolean(read, "SKIP_CREDENTIAL_VERIFICATION")? != Some(true),
        "SKIP_CREDENTIAL_VERIFICATION=true is not supported, because this server always checks credentials. For development, remove it and approve your own identity once with `ph-rs identity create` and `ph-rs identity grant`, or run without AUTH_ENABLED on a loopback address"
    );
    ensure!(
        enabled != Some(false) || licensed || current == Policy::Open,
        "AUTH_ENABLED conflicts with the configured authorization policy"
    );
    let authenticated = licensed || enabled.unwrap_or(current != Policy::Open);
    ensure!(
        documents != Some(true) || authenticated,
        "document permissions require authentication"
    );
    ensure!(
        boolean(read, "RESOLVE_CALLER_IDENTITY")? != Some(false)
            || (!authenticated && !auth.require_authenticated_caller),
        "caller identity resolution is required for this authorization policy"
    );
    let policy = if documents.unwrap_or(current == Policy::DocumentPermissions) {
        Policy::DocumentPermissions
    } else if authenticated && (!licensed || current == Policy::AdminOnly) {
        Policy::AdminOnly
    } else {
        Policy::Open
    };
    ensure!(
        explicit.is_none_or(|p| p == policy),
        "authentication flags conflict with PH_SWITCHBOARD_AUTH_POLICY"
    );
    auth.policy = policy;
    if let Some(value) = read("PH_SWITCHBOARD_ADMINS").or_else(|| read("ADMINS")) {
        auth.admins = value
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase)
            .collect();
    }
    if let Some(enabled) = read("DEFAULT_PROTECTION") {
        auth.protected_by_default = enabled
            .trim()
            .to_ascii_lowercase()
            .parse()
            .context("invalid DEFAULT_PROTECTION")?;
    }
    Ok(())
}
impl Config {
    pub(super) fn telemetry_environment(&mut self, read: Read<'_>) -> Result<()> {
        // The TypeScript name may already include the metrics path.
        let endpoint = read("PH_OTEL_ENDPOINT").or_else(|| {
            let url = read("OTEL_EXPORTER_OTLP_ENDPOINT")?;
            let base = url.trim_end_matches('/');
            Some(base.strip_suffix("/v1/metrics").unwrap_or(base).to_owned())
        });
        if let Some(endpoint) = endpoint {
            self.telemetry.get_or_insert_default().endpoint = endpoint;
        }
        let traces = read("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| read("TEMPO_ENDPOINT"));
        if let Some(endpoint) = traces {
            let options = self.telemetry.get_or_insert_with(|| ph_telemetry::Options {
                metrics: false,
                ..Default::default()
            });
            options.traces_endpoint = Some(endpoint);
        }
        if let Some(options) = &mut self.telemetry {
            let known = [
                ("tenant.id", "TENANT_ID"),
                ("deployment.environment", "NODE_ENV"),
            ];
            for (key, name) in known {
                if let Some(value) = read(name) {
                    options.attributes.insert(key.into(), value);
                }
            }
            if let Some(text) = read("OTEL_RESOURCE_ATTRIBUTES") {
                options.attributes.extend(attributes(&text)?);
            }
            if let Some(name) = options.attributes.remove("service.name") {
                options.service_name = name;
            }
            if let Some(name) = read("OTEL_SERVICE_NAME") {
                options.service_name = name;
            }
            if let Some(ms) = read("OTEL_METRIC_EXPORT_INTERVAL") {
                options.interval_ms = ms
                    .parse()
                    .context("OTEL_METRIC_EXPORT_INTERVAL must be a number of milliseconds")?;
            }
        }
        if read("OTEL_SDK_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
            self.telemetry = None;
        }
        if let Some(dsn) = read("SENTRY_DSN") {
            self.error_reports.get_or_insert_default().dsn = dsn;
        }
        if let Some(reports) = &mut self.error_reports {
            if let Some(name) = read("SENTRY_ENV") {
                reports.environment = Some(name);
            }
            if let Some(name) = read("SENTRY_RELEASE") {
                reports.release = Some(name);
            }
        }
        Ok(())
    }
}
