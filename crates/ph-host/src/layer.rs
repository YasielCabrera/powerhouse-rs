//! `config.switchboard` of a host file: the settings of a TypeScript server.
//! Each one that Rust has acts as the environment variable with the same
//! meaning, so the project file, this file and the environment combine key by
//! key, as in TypeScript.
use super::*;
use serde::de::{Deserializer, Error as _};
use settings::{SwitchboardConfig, SwitchboardRunner, choices, settings};

choices! {
    Access { Open Licensed }
    RenownSource { Remote Kept #[serde(rename = "self")] Own }
    Gateway { Apollo Mercurius Stitching }
    Validation { Log Refuse }
    Vacuum { Off Quiet Forced }
}

/// `auto` or a number of workers.
#[derive(Clone, Debug)]
pub(crate) struct Count(String);
impl<'de> Deserialize<'de> for Count {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        match Value::deserialize(input)? {
            Value::String(text) if text == "auto" => Ok(Self(text)),
            Value::Number(count) if count.is_u64() => Ok(Self(count.to_string())),
            _ => Err(D::Error::custom("expected auto or a whole number")),
        }
    }
}

settings! {
    Layer {
        server: ServerLayer,
        storage: StorageLayer,
        auth: Auth,
        inspection: Inspection,
        workers: Workers,
        packages: Packages,
        features: Features,
        attachments: Attachments,
        identity: Identity,
        config_file: String,
    }
    ServerLayer {
        strict_port: bool,
        base_path: String,
        public_url: String,
        host: String,
        gateway_adapter: Gateway,
        // Refused before the types are read.
        https: Value,
    }
    StorageLayer {
        in_memory: bool,
        user_data_dir: String,
        pglite: Pglite,
        migrate_pglite: bool,
        force_pg_version: u32,
        keyframes: ph_runtime::KeyframeSettings,
    }
    Pglite { fsync: bool, workers: bool, worker_memory_mb: u32, vacuum_full: VacuumFull, }
    VacuumFull { mode: Vacuum, above_mb: f64, quiet_ms: f64, max_defer_ms: f64, }
    Auth {
        enabled: bool,
        resolve_identity: bool,
        require_authenticated_caller: bool,
        require_authenticated_caller_exempt_paths: Vec<String>,
        admins: Vec<String>,
        default_protection: bool,
        attachment_reads_follow_document_policy: bool,
        document_permissions: DocumentPermissions,
        skip_credential_verification: bool,
        credential_cache_ttl_ms: u64,
        ws_recheck_ms: f64,
        owner_claim: bool,
        offline_credentials: bool,
        access: AccessLayer,
        renown: RenownLayer,
    }
    DocumentPermissions { enabled: bool, cache_ttl_ms: u64, }
    AccessLayer {
        mode: Access,
        gate_url: String,
        gate_token: String,
        app_id: String,
        grace_ms: u64,
    }
    RenownLayer { source: RenownSource, url: String, switchboard_url: String, }
    Inspection { enabled: bool, admin: bool, calls_per_minute: u32, }
    Workers { executor: Executor, host_pool_size: u32, projection: Projection, }
    Executor { count: Count, pool_size: u32, acquire_timeout_ms: u64, }
    Projection { enabled: bool, pool_size: u32, }
    Packages {
        registry_url: String,
        registry_packages: Vec<String>,
        list: Vec<String>,
        disable_local: bool,
        host_validation: Validation,
    }
    Features {
        mcp: bool,
        workflows: bool,
        document_model_subgraphs: bool,
        privacy: PrivacyLayer,
    }
    PrivacyLayer {
        enabled: bool,
        deployment_secret: String,
        interval_ms: u64,
        deadline_ms: u64,
        marker_grace_ms: u64,
        purge_timeout_ms: u64,
    }
    Attachments {
        storage: AttachmentStorage,
        url_signing_secret: String,
        download_target_max_ttl_seconds: u32,
        service_url: String,
    }
    AttachmentStorage { kind: AttachmentKind, s3: Value, }
    Identity { keypair_path: String, require_existing: bool, base_url: String, }
}
choices! {
    AttachmentKind { Filesystem S3 }
}

/// What a TypeScript server reads from this file, by the names of the
/// variables that set the same things.
pub(crate) type Variables = BTreeMap<&'static str, String>;

type Switchboard = Member<SwitchboardRunner, SwitchboardConfig>;

impl Switchboard {
    fn refused(&self, key: &str, instead: &str) -> anyhow::Error {
        anyhow::anyhow!(
            "{}: a Rust host does not support config.switchboard.{key}. {instead}",
            self.label
        )
    }

    /// The variables that this file replaces, and the settings that would
    /// make the server less safe or lose data without them.
    pub fn variables(&self, notices: &mut Vec<String>) -> Result<Variables> {
        let mut set = Variables::new();
        let Some(layer) = &self.config.switchboard else {
            return Ok(set);
        };
        let mut unused = |key: &str, given: bool, why: &str| {
            if given {
                notices.push(self.unused(&format!("config.switchboard.{key}"), why));
            }
        };
        let mut put = |name: &'static str, value: Option<String>| {
            if let Some(value) = value {
                set.insert(name, value);
            }
        };
        let flag = |value: Option<bool>| value.map(|v| v.to_string());
        let secret = "It is a secret, so keep it out of the file. Set";
        if layer.config_file.is_some() {
            return Err(self.refused("configFile", "The server reads powerhouse.config.json of the project. Choose the project with --project"));
        }

        let server = layer.server.clone().unwrap_or_default();
        let public = server.public_url;
        unused(
            "server.strictPort",
            server.strict_port == Some(false),
            STRICT,
        );
        unused(
            "server.gatewayAdapter",
            server.gateway_adapter.is_some_and(|v| v != Gateway::Apollo),
            "The GraphQL gateway of Rust has no adapters.",
        );
        put("BASE_PATH", server.base_path);

        let storage = layer.storage.clone().unwrap_or_default();
        if storage.user_data_dir.is_some() {
            return Err(self.refused(
                "storage.userDataDir",
                "Choose the folder for the data with --user-data or PH_USER_DATA_DIR",
            ));
        }
        let sqlite = "A Rust server stores its documents in SQLite or PostgreSQL.";
        unused("storage.pglite", storage.pglite.is_some(), sqlite);
        unused(
            "storage.migratePglite",
            storage.migrate_pglite == Some(true),
            sqlite,
        );
        unused(
            "storage.forcePgVersion",
            storage.force_pg_version.is_some(),
            sqlite,
        );
        let keyframes = storage.keyframes.map(|rules| serde_json::to_string(&rules));
        put("PH_KEYFRAMES", keyframes.transpose()?);

        let auth = layer.auth.clone().unwrap_or_default();
        let access = auth.access.unwrap_or_default();
        let renown = auth.renown.unwrap_or_default();
        let permissions = auth.document_permissions.unwrap_or_default();
        if auth.skip_credential_verification == Some(true) {
            return Err(self.refused(
                "auth.skipCredentialVerification",
                "It always verifies credentials. Remove this setting",
            ));
        }
        if access.gate_token.is_some() {
            return Err(self.refused(
                "auth.access.gateToken",
                &format!("{secret} VETRA_GATE_TOKEN in the environment"),
            ));
        }
        if renown.source.is_some_and(|v| v != RenownSource::Remote) {
            return Err(self.refused(
                "auth.renown.source other than remote",
                "To host credentials on this server, set node.renownDirectory in the --config file of ph-rs serve",
            ));
        }
        unused(
            "auth.attachmentReadsFollowDocumentPolicy",
            auth.attachment_reads_follow_document_policy == Some(false),
            "Attachment reads always follow the policy of a document that references them.",
        );
        let live = "Permissions are not cached, and open subscriptions are checked every second.";
        unused(
            "auth.documentPermissions.cacheTtlMs",
            permissions.cache_ttl_ms.is_some(),
            live,
        );
        unused("auth.wsRecheckMs", auth.ws_recheck_ms.is_some(), live);
        unused(
            "auth.ownerClaim",
            auth.owner_claim == Some(true),
            "Nobody becomes the administrator by signing in first. List the administrators in auth.admins.",
        );
        unused(
            "auth.offlineCredentials",
            auth.offline_credentials == Some(true),
            "While Renown is away, the server knows only the credentials in its cache.",
        );
        if permissions.enabled == Some(true) && auth.default_protection.is_none() {
            notices.push(format!("{}: without config.switchboard.auth.defaultProtection or DEFAULT_PROTECTION, a Rust server refuses callers without a grant on documents that have no permissions of their own. The TypeScript server lets them read and write these documents.", self.label));
        }
        let mut unused = |key: &str, given: bool, why: &str| {
            if given {
                notices.push(self.unused(&format!("config.switchboard.{key}"), why));
            }
        };
        put("AUTH_ENABLED", flag(auth.enabled));
        put("RESOLVE_CALLER_IDENTITY", flag(auth.resolve_identity));
        put(
            "REQUIRE_AUTHENTICATED_CALLER",
            flag(auth.require_authenticated_caller),
        );
        for (key, name, list) in [
            (
                "requireAuthenticatedCallerExemptPaths",
                "REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS",
                auth.require_authenticated_caller_exempt_paths,
            ),
            ("admins", "ADMINS", auth.admins),
        ] {
            // The variable separates its items with commas.
            ensure!(
                list.iter()
                    .flatten()
                    .all(|item| !item.trim().is_empty() && !item.contains(',')),
                "{}: config.switchboard.auth.{key} must be a list with one value in each item",
                self.label
            );
            put(name, list.map(|list| list.join(",")));
        }
        put("DEFAULT_PROTECTION", flag(auth.default_protection));
        put("DOCUMENT_PERMISSIONS_ENABLED", flag(permissions.enabled));
        put(
            "CREDENTIAL_VERIFICATION_CACHE_TTL_MS",
            auth.credential_cache_ttl_ms.map(|v| v.to_string()),
        );
        put(
            "ACCESS",
            access.mode.map(|mode| match mode {
                Access::Open => "open".into(),
                Access::Licensed => "licensed".into(),
            }),
        );
        put("VETRA_GATE_URL", access.gate_url);
        put("VETRA_APP_ID", access.app_id);
        put(
            "ACCESS_GATE_GRACE_MS",
            access.grace_ms.map(|v| v.to_string()),
        );
        put("RENOWN_URL", renown.url);
        put("SWITCHBOARD_URL", renown.switchboard_url);

        let inspection = layer.inspection.clone().unwrap_or_default();
        put("INSPECTION_ENABLED", flag(inspection.enabled));
        put("INSPECTION_ADMIN_ENABLED", flag(inspection.admin));
        put(
            "PH_INSPECTION_CALLS_PER_MINUTE",
            inspection.calls_per_minute.map(|v| v.to_string()),
        );

        let workers = layer.workers.clone().unwrap_or_default();
        let executor = workers.executor.unwrap_or_default();
        let projection = workers.projection.unwrap_or_default();
        let pool = "One pool serves every worker. Size it with workers.hostPoolSize.";
        unused(
            "workers.executor.poolSize",
            executor.pool_size.is_some(),
            pool,
        );
        unused(
            "workers.projection.poolSize",
            projection.pool_size.is_some(),
            pool,
        );
        put("REACTOR_WORKERS", executor.count.map(|count| count.0));
        put(
            "REACTOR_DB_ACQUIRE_TIMEOUT_MS",
            executor.acquire_timeout_ms.map(|v| v.to_string()),
        );
        put(
            "REACTOR_DB_POOL_SIZE_HOST",
            workers.host_pool_size.map(|v| v.to_string()),
        );
        put("REACTOR_PROJECTION_WORKER", flag(projection.enabled));

        let packages = layer.packages.clone().unwrap_or_default();
        unused(
            "packages.registryUrl",
            packages.registry_url.is_some(),
            REGISTRY,
        );
        unused(
            "packages.hostValidation",
            packages.host_validation.is_some(),
            "The server refuses a package that does not match its approved manifest.",
        );

        let features = layer.features.clone().unwrap_or_default();
        put(
            "DOCUMENT_MODEL_SUBGRAPHS_ENABLED",
            flag(features.document_model_subgraphs),
        );
        let privacy = features.privacy.unwrap_or_default();
        if privacy.deployment_secret.is_some() {
            return Err(self.refused(
                "features.privacy.deploymentSecret",
                &format!("{secret} PH_PRIVACY_DEPLOYMENT_SECRET in the environment"),
            ));
        }

        let attachments = layer.attachments.clone().unwrap_or_default();
        if attachments.url_signing_secret.is_some() {
            return Err(self.refused(
                "attachments.urlSigningSecret",
                &format!("{secret} PH_ATTACHMENT_URL_SIGNING_SECRET in the environment"),
            ));
        }
        let storage = attachments.storage.unwrap_or_default();
        if storage.kind == Some(AttachmentKind::S3) || storage.s3.is_some() {
            return Err(self.refused(
                "attachments.storage.s3",
                "It holds secrets, so keep it out of the file. Set PH_ATTACHMENT_STORAGE=s3 and the PH_ATTACHMENT_S3_ variables in the environment",
            ));
        }
        put(
            "ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS",
            attachments
                .download_target_max_ttl_seconds
                .map(|v| v.to_string()),
        );
        unused(
            "attachments.serviceUrl",
            public.is_some() && attachments.service_url.is_some(),
            "server.publicUrl is also the address of attachments.",
        );
        put("PUBLIC_URL", public.or(attachments.service_url));

        let identity = layer.identity.clone().unwrap_or_default();
        if identity.keypair_path.is_some() || identity.require_existing == Some(true) {
            return Err(self.refused(
                "identity.keypairPath and identity.requireExisting",
                "The key of the server is in its data folder. To give it another one, set PH_RENOWN_PRIVATE_KEY in the environment",
            ));
        }
        unused(
            "identity.baseUrl",
            identity.base_url.is_some(),
            "Set auth.renown.url for the server that verifies credentials.",
        );
        Ok(set)
    }

    /// The timings of the erasure of data, for the settings of the server.
    /// In TypeScript the plugin and this setting turn it on together.
    pub fn privacy(&self, notices: &mut Vec<String>) -> Option<Value> {
        const PLUGIN: &str = "@powerhousedao/switchboard/plugins/privacy";
        let layer = self.config.switchboard.as_ref()?;
        let privacy = layer.features.as_ref()?.privacy.as_ref()?;
        let entries = self.runner.plugins.as_ref();
        let listed = entries.is_none_or(|all| {
            all.iter()
                .any(|entry| *entry == PLUGIN || entry["module"] == PLUGIN)
        });
        if privacy.enabled != Some(true) || !listed {
            notices.push(self.unused(
                "config.switchboard.features.privacy",
                if listed {
                    "Set its key enabled to true."
                } else {
                    "Add @powerhousedao/switchboard/plugins/privacy to runner.plugins."
                },
            ));
            return None;
        }
        let mut options = json!({});
        for (key, value) in [
            ("intervalMs", privacy.interval_ms),
            ("deadlineMs", privacy.deadline_ms),
            ("markerGraceMs", privacy.marker_grace_ms),
            ("purgeTimeoutMs", privacy.purge_timeout_ms),
        ] {
            if let Some(value) = value {
                options[key] = json!(value);
            }
        }
        Some(options)
    }
}
