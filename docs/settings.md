# Settings and environment variables

This page lists every option, variable and setting of the server, every variable of `ph-rs` and the desktop apps, and the bindings of the Worker. The other guides explain when to use them.

- `ph-switchboard`, `ph-rs switchboard`, `ph-rs run` and `ph-rs dev` use the same settings.
- Settings come from several places, and [each layer wins over the ones before it](operations.md#where-a-server-reads-its-settings): defaults, `powerhouse.config.json`, the `--config` file, `.env`, the shell and the options.
- `ph-switchboard --check` tests the settings and exits.
- The column "In a Worker" tells what a setting does for [a Switchboard in a Durable Object](worker.md#settings-and-secrets): it works, it has no meaning and the log has a warning, or the server refuses to start with it.
- A settings file holds the name of the variable with a secret, and not the secret itself. The exception is `errorReports.dsn`. Prefer `SENTRY_DSN` for it.

A test compares this page with the source, and fails for a missing setting or variable. To change the text of a setting, change its doc comment in the source. Then run `PH_WRITE_REFERENCE=1 cargo test --locked -p ph-switchboard --lib reference`.

## Options

These are the options of `ph-switchboard`. The options of `ph-rs` are in `ph-rs COMMAND --help` and [the table of runtime options](operations.md#configuration-and-services).

<!-- options -->

| Option | Variable | Purpose |
| --- | --- | --- |
| `--config` | `PH_SWITCHBOARD_CONFIG` | JSON settings. Relative paths resolve from this file |
| `--host` |  | The address to listen on |
| `--port` |  | The port to listen on. 0 takes a free one |
| `--data-dir` |  | The folder of the store, the keys and the attachments |
| `--memory` |  | Keep all documents in memory. They are gone after a stop |
| `--role` |  | What this server does among several ones with one store: `all`, `requests` or `background` |
| `--examples` |  | Serve the example models of the tutorials |
| `--no-examples` |  | Remove the example models that the settings file enables |
| `--no-attachments` |  | Do not store or serve files |
| `--connect` |  | Serve the ZIP of a Connect web application at the root of the server |
| `--connect-sha256` |  | The digest that the web application must have |
| `--rebuild` |  | Apply the stored operations of every document again at the start |
| `--confirm-open` |  | Accept, for this start, access settings that open documents which were protected before. Later starts do not need it |
| `--workers` |  | The most reducers at the same time. 0 runs one after the other |
| `--projection-worker` |  | Update the read models in a separate task |
| `--package` |  | The `powerhouse.json` of a package. Repeat it for more packages |
| `--check` |  | Prepare the store, models and schemas and exit without listening |

<!-- /options -->

## Environment variables

Booleans are `true` or `false`. Lists have commas between their items. A wrong value stops the start, except for `LOG_LEVEL` and `RUST_LOG`, which then have no effect, and for a `DATABASE_URL` of another database, which gives a warning.

### Address and store

| Variable | Setting | Purpose |
| --- | --- | --- |
| `PH_SWITCHBOARD_CONFIG` | | The path of the settings file, as `--config` |
| `PH_NO_DOTENV` | | `1` ignores the `.env` file. Set it in the shell |
| `PH_SWITCHBOARD_HOST` | `server.host` | The address to listen on |
| `PH_SWITCHBOARD_PORT`, `PORT` | `server.port` | The port. The first name wins |
| `BASE_PATH` | `server.prefix` | The path of all routes |
| `PH_SWITCHBOARD_PUBLIC_URL`, `PUBLIC_URL`, `RENDER_EXTERNAL_URL`, `HEROKU_APP_DEFAULT_DOMAIN_NAME` | `server.publicUrl` | The address that clients use. The first name wins. A domain without a scheme gets `https://` |
| `PH_SYNC_URL` | `server.syncUrl` | The [second address](operations.md#run-on-a-platform-with-small-requests) for sync, on another server with the same store. A domain without a scheme gets `https://` |
| `PH_CONNECTION_SECONDS` | `server.limits.connectionSeconds` | The longest time of one [WebSocket or event stream](operations.md#request-limits). Then the client opens it again. Without it there is no such time |
| `PH_PLATFORM` | `server.limits.platform` | `vercel` keeps requests and answers within the [limits of that platform](operations.md#run-on-a-platform-with-small-requests) |
| `PH_SWITCHBOARD_ORIGINS` | `server.origins` | The web pages that can use the server |
| `PH_SWITCHBOARD_ALLOWED_HOSTS` | `server.allowedHosts` | More host names for requests |
| `PH_ALLOW_PUBLIC_OPEN` | `server.allowPublicOpen` | Accept the policy `OPEN` on a network address |
| `PH_USER_DATA_DIR` | `node.dataDir` | The folder of the server |
| `PH_REACTOR_DATABASE_URL`, `PH_SWITCHBOARD_DATABASE_URL` | `node.postgresEnv` | The URL of PostgreSQL for the documents. The first name wins |
| `DATABASE_URL` | `extensionDatabase` | The URL of PostgreSQL for [the tables of packages](operations.md#store-the-tables-of-packages) |
| `REACTOR_DB_POOL_SIZE_HOST` | `node.postgresConnections` | The most connections to PostgreSQL. 8 when nothing sets it |
| `REACTOR_DB_ACQUIRE_TIMEOUT_MS` | `node.postgresAcquireTimeoutMs` | The wait for a connection. 30,000 when nothing sets it |
| `PH_INSTANCES` | `node.instances` | `many` lets [several servers share the store](operations.md#several-servers-with-one-store) |
| `PH_ROLE` | `node.role` | `requests` or `background` [separates the requests from the background work](operations.md#separate-the-requests-from-the-background-work). The default is `all` |
| `PH_LEASE_WAIT_MS` | `server.leaseWaitMs` | [The wait for another server](operations.md#one-writer-for-each-store) with the same store |
| `PH_ALLOW_TYPESCRIPT_DATABASE` | `node.allowTypescriptDatabase` | Use a database that [a TypeScript server](moving.md) used |

### Identity and access

| Variable | Setting | Purpose |
| --- | --- | --- |
| `PH_SWITCHBOARD_AUTH_POLICY` | `authorization.policy` | `OPEN`, `ADMIN_ONLY` or `DOCUMENT_PERMISSIONS` |
| `AUTH_ENABLED` | `authorization.policy` | `true` selects `ADMIN_ONLY` |
| `DOCUMENT_PERMISSIONS_ENABLED` | `authorization.policy` | `true` selects `DOCUMENT_PERMISSIONS`. It needs `AUTH_ENABLED` or a policy with sign-in |
| `PH_SWITCHBOARD_ADMINS`, `ADMINS` | `authorization.admins` | The addresses of the administrators. The first name wins |
| `DEFAULT_PROTECTION` | `authorization.protectedByDefault` | Protect documents without permissions of their own |
| `REQUIRE_AUTHENTICATED_CALLER` | `authorization.requireAuthenticatedCaller` | Refuse every request without a valid token |
| `REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS` | `authorization.requireAuthenticatedCallerExemptPaths` | Paths that need no token then |
| `PH_TOKEN_MAX_SECONDS` | `authorization.maxTokenSeconds` | The longest time that a token can still be valid |
| `RENOWN_SOURCE` | `node.renown` | `remote`, or `self` with `node.renownDirectory` |
| `PH_RENOWN_URL`, `RENOWN_URL` | `node.renown.url` | A Renown service with the REST interface |
| `PH_RENOWN_SWITCHBOARD_URL`, `SWITCHBOARD_URL` | `node.renown.url` | A Switchboard with the credentials. `SWITCHBOARD_URL` wins over `RENOWN_URL` |
| `PH_RENOWN_CACHE_TTL_MS`, `CREDENTIAL_VERIFICATION_CACHE_TTL_MS` | `node.renown.cacheTtlMs` | How long an answer of the service counts |
| `PH_RENOWN_CACHE_ENTRIES` | `node.renown.cacheEntries` | The most answers of the service to keep in memory |
| `PH_RENOWN_PRIVATE_KEY` | | Secret. The application key as a JSON Web Key pair, in place of the key file in `node.dataDir` |
| `PH_RENOWN_NEXT_PRIVATE_KEY` | | Secret, only in a Worker. The next key, to [change the signing key](worker.md#change-the-keys) |
| `PH_IDENTITY_STORE` | `node.identityStore` | `file` or `store`. [Where the account, the owner and the accepted credentials are](operations.md#keep-the-identity-in-the-store) |
| `PH_ACCOUNT_CREDENTIAL` | | The signed credential of the account of this server as JSON, in place of the account in `node.dataDir` or in the store |
| `ACCESS` | `authorization.access.mode` | `open` or `licensed` |
| `VETRA_GATE_URL` | `authorization.access.gateUrl` | The address of the gate service |
| `VETRA_GATE_TOKEN` | `authorization.access.gateTokenEnv` | Secret. The token for the gate service |
| `VETRA_APP_ID` | `authorization.access.appId` | The ID of this application there |
| `ACCESS_GATE_GRACE_MS` | `authorization.access.graceMs` | How long an earlier answer of the gate counts |
| `PH_GATE_CACHE_ENTRIES` | `authorization.access.cacheEntries` | The most answers of the gate to keep in memory |
| `RESOLVE_CALLER_IDENTITY` | | `false` is only accepted with the policy `OPEN` |
| `SKIP_CREDENTIAL_VERIFICATION` | | `true` stops the start. See [develop without a Renown service](operations.md#develop-without-a-renown-service) |

### Reactor and models

| Variable | Setting | Purpose |
| --- | --- | --- |
| `REACTOR_WORKERS` | `node.workers` | `auto`, or 0 to 256 reducers at the same time |
| `REACTOR_PROJECTION_WORKER` | `node.projectionWorker` | Update the read models in a separate task |
| `MAX_SKIP_THRESHOLD` | `node.maxRewind` | [How many operations a late edit can move](operations.md#execution-and-service-settings). 1,000 when nothing sets it |
| `PH_KEYFRAMES` | `node.keyframes` | The keyframe settings as JSON |
| `PH_JOB_RETENTION_DAYS` | `node.jobRetentionDays` | Days to keep the receipt of a job |
| `PH_CHANNEL_RETENTION_DAYS` | `node.channelRetentionDays` | Days to keep the channel of a client that does not come back |
| `PH_CHANNEL_CACHE_MINUTES` | `node.channelCacheMinutes` | Minutes to keep the documents of a client in memory after its last exchange |
| `PH_STATE_CACHE_MB` | `node.stateCacheMb` | Megabytes of memory for the document states that wait for the processors of packages |
| `PH_RECORD_CACHE_MB` | `node.recordCacheMb` | Megabytes of memory for the records of the store that the server uses again and again |
| `REACTOR_DOCUMENT_DECISIONS` | `node.protocol.featureFlags.documentDecisions` | A replay rule. All peers need the same one |
| `REACTOR_AUTH_ENFORCEMENT` | `node.protocol.featureFlags.authEnforcement` | The same |
| `REACTOR_AUTH_GROUPS` | `node.protocol.featureFlags.authGroups` | The same |
| `REACTOR_AUTH_CONDITIONS` | `node.protocol.featureFlags.authConditions` | The same |
| `REACTOR_UNDO_V3` | `node.protocol.featureFlags.undoV3` | Only `true` is supported |
| `CREATE_SIGNATURE_POLICY` | `node.protocol.createSignaturePolicy` | Only `v2-required` is supported |
| `REACTOR_UNSUPPORTED_STORED_DOCUMENTS` | `node.protocol.unsupportedStoredDocuments` | Only `refuse` is supported |
| `PH_MODEL_CALL_SECONDS` | `node.modelLimits.callSeconds` | [Limits of model packages](operations.md#job-and-model-limits) |
| `PH_MODEL_WORKER_MEMORY_MB` | `node.modelLimits.workerMemoryMb` | The same |
| `PH_MODEL_MAX_MESSAGE_BYTES` | `node.modelLimits.maxMessageBytes` | The same |

### Files

| Variable | Setting | Purpose |
| --- | --- | --- |
| `PH_ATTACHMENT_STORAGE` | `attachments.bucket`, `attachments.s3` | `filesystem` or `s3`. `s3` needs the first five names below |
| `PH_ATTACHMENT_S3_BUCKET` | `attachments.bucket` | The bucket |
| `PH_ATTACHMENT_S3_ENDPOINT` | `attachments.s3.endpoint` | The address of the service |
| `PH_ATTACHMENT_S3_REGION` | `attachments.s3.region` | The region |
| `PH_ATTACHMENT_S3_ACCESS_KEY_ID` | | Secret. The access key |
| `PH_ATTACHMENT_S3_SECRET_ACCESS_KEY` | | Secret. The secret of the access key |
| `S3_ATTACHMENT_PREFIX` | `attachments.s3.prefix` | The start of each object name |
| `PH_ATTACHMENT_S3_FORCE_PATH_STYLE` | `attachments.s3.forcePathStyle` | Put the bucket in the path |
| `PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS` | `attachments.reservationTtlSeconds` | The time for an upload to S3. 900 when nothing sets it |
| `PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS` | `attachments.downloadTtlSeconds` | The same as the next variable, for a server with S3. It counts only when the next one is not set |
| `ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS` | `attachments.downloadTtlSeconds` | The longest time that a download link works, and the time of a link when the client asks for none. 300 when nothing sets it, and at most seven days |
| `PH_ATTACHMENT_URL_SIGNING_SECRET` | `attachments.signingSecretEnv` | Secret. It signs the download links, with at least 32 characters |
| `PH_ATTACHMENT_MAX_BYTES` | `attachments.maxBytes` | The largest file |
| `PH_ATTACHMENT_ACCOUNT_MAX_BYTES` | `attachments.maxAccountBytes` | The most bytes of one account |
| `PH_ATTACHMENT_ANONYMOUS_MAX_BYTES` | `attachments.maxAnonymousBytes` | The most bytes of all callers without an account together. 1 GiB when nothing sets it |
| `PH_ATTACHMENT_TOTAL_MAX_BYTES` | `attachments.maxTotalBytes` | The most bytes of all files |
| `PH_ATTACHMENT_MAX_OPEN_RESERVATIONS` | `attachments.maxOpenReservations` | Open uploads of one account |
| `PH_ATTACHMENT_UPLOAD_MEMORY_MB` | `attachments.uploadMemoryMb` | Megabytes of memory that all uploads to a bucket share. 80 when nothing sets it, and at least 10 |
| `PH_ATTACHMENT_UNUSED_DAYS` | `attachments.unusedDays` | Days to keep an unused file |
| `ATTACHMENT_READS_FOLLOW_DOCUMENT_POLICY` | | Always `true` here. Another value has no effect |

### Parts of the server

| Variable | Setting | Purpose |
| --- | --- | --- |
| `PH_CONNECT_BUNDLE` | `server.connect.bundle` | The ZIP of a Connect site, as `--connect` |
| `PH_CONNECT_SHA256` | `server.connect.sha256` | The digest of the ZIP |
| `PH_CONNECT_CONFIG_JSON` | `server.connect.settings` | [Settings of the site](connect.md#change-the-settings-of-one-deployment) as JSON |
| `PH_CONNECT_CONTENT_SECURITY_POLICY` | `server.connect.contentSecurityPolicy` | [The policy of the pages](connect.md#limit-what-the-pages-can-load) |
| `DOCUMENT_MODEL_SUBGRAPHS_ENABLED` | `server.modelGraphs` | A GraphQL schema for each model |
| `INSPECTION_ENABLED` | `server.inspection` | The integrity and progress graph. [Who can read what](operations.md#who-can-use-the-inspector) |
| `INSPECTION_ADMIN_ENABLED` | `server.inspectionAdmin` | The inspection calls that change something |
| `PH_INSPECTION_CALLS_PER_MINUTE` | `server.inspectionCallsPerMinute` | Integrity checks of one caller |
| `PH_ANALYTICS_ENABLED` | `analytics` | [Analytics](operations.md#analytics) |
| `MCP_ENABLED` | `mcp` | `false` turns [the MCP tools](operations.md#mcp-tools) off |
| `PH_MCP_ALLOW_WRITES` | `mcp.allowWrites` | Offer the tools that change documents |
| `PH_PRIVACY_ENABLED` | `privacy` | The graph that erases documents |
| `PH_PRIVACY_DEPLOYMENT_SECRET` | | Secret. `privacy` needs it |
| `PH_PRIVACY_INTERVAL_MS` | `privacy.intervalMs` | The time between two steps of an open request |
| `PH_PRIVACY_DEADLINE_DAYS` | `privacy.deadlineMs` | The time for a request, in days |
| `PH_PRIVACY_MARKER_GRACE_DAYS` | `privacy.markerGraceMs` | The wait for peers, in days |
| `PH_PRIVACY_PURGE_TIMEOUT_MINUTES` | `privacy.purgeTimeoutMs` | The time for one document, in minutes |

### Code of packages

| Variable | Setting | Purpose |
| --- | --- | --- |
| `PH_STRICT_EXTENSIONS` | `strictExtensions` | Stop the start when a package subgraph fails |
| `PH_EXTENSION_CALL_SECONDS` | `extensionLimits.callSeconds` | [Limits of package code](operations.md#limit-the-code-of-packages) |
| `PH_EXTENSION_PROCESSOR_SECONDS` | `extensionLimits.processorSeconds` | The same |
| `PH_EXTENSION_WORKER_MEMORY_MB` | `extensionLimits.workerMemoryMb` | The same |
| `PH_EXTENSION_MAX_MESSAGE_BYTES` | `extensionLimits.maxMessageBytes` | The same |
| `PH_EXTENSION_IDLE_SECONDS` | `extensionLimits.idleSeconds` | [Processes of a package](operations.md#processes-of-a-package) |
| `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`, `PGSSLMODE` | | The parts that the PostgreSQL URL does not have |
| `PH_HYPERCORE_ROOT` | | A folder with the npm packages for `node.hypercore` |

### Workflows

| Variable | Setting | Purpose |
| --- | --- | --- |
| `PH_WORKFLOWS_ENABLED` | `workflowRuntime` | Run workflows. `1` and `0` work too |
| `PH_WORKFLOWS_DOCUMENTS` | `workflowDocuments` | Also run [workflow documents](operations.md#run-workflow-documents) |
| `PH_WORKFLOWS_SECRETS_MASTER_KEY` | | Secret. The key that encrypts the secrets of workflows, in place of the key in `node.dataDir` |
| `PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY` | | Secret. The next key, for [`ph-rs workflow secrets rotate`](operations.md#2-replace-the-keys) |
| `PH_WORKFLOWS_RUNS_IN_FLIGHT` | `workflowLimits.maxParallel` | [Limits of workflow runs](operations.md#workflow-limits-and-addresses) |
| `PH_WORKFLOWS_MAX_QUEUED_FIRINGS` | `workflowLimits.maxQueuedPerWorkflow` | The same |
| `PH_WORKFLOWS_PIECE_MAX_FILE_BYTES` | `workflowLimits.fileBytes` | The same |
| `PH_WORKFLOWS_POLL_INTERVAL_MS` | `workflowLimits.pollIntervalMs` | The same |
| `PH_WORKFLOWS_WEBHOOK_RECONCILE_MS` | `workflowLimits.webhookReconcileMs` | The same |
| `PH_WORKFLOWS_WEBHOOK_TIMEOUT_MS` | `workflowLimits.webhookTimeoutMs` | The same |
| `PH_WORKFLOWS_WORKER_MEMORY_MB` | `workflowLimits.workerMemoryMb` | The same |
| `PH_WORKFLOWS_WORKER_MAX_REQUESTS` | `workflowLimits.workerMaxRequests` | The same |
| `PH_WORKFLOWS_EGRESS_ALLOW_ADDRESSES` | `workflowLimits.allowAddresses` | The same |
| `PH_WORKFLOWS_RUN_RETENTION_DAYS` | `workflowLimits.retentionDays` | The same. `0` keeps every run |

### Logs, metrics and errors

| Variable | Setting | Purpose |
| --- | --- | --- |
| `RUST_LOG` | | Log levels by module, such as `info,ph_sync=debug` |
| `LOG_LEVEL` | | One log level, when `RUST_LOG` is not set |
| `PH_METRICS_ADDRESS` | `server.metricsAddress` | Another address that only serves `/metrics` |
| `PH_METRICS_TOKEN` | `server.metricsTokenEnv` | Secret. A token that can only read `/metrics` |
| `PH_RUN_DUE_TOKEN` | `server.runDueTokenEnv` | Secret. The token of [`/operator/run-due`](operations.md#separate-the-requests-from-the-background-work), for a server with `node.role` `requests` |
| `PH_OTEL_ENDPOINT`, `OTEL_EXPORTER_OTLP_ENDPOINT` | `telemetry.endpoint` | The collector for metrics and traces. The first name wins |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `TEMPO_ENDPOINT` | `telemetry.tracesEndpoint` | The full URL for traces. The first name wins |
| `OTEL_METRIC_EXPORT_INTERVAL` | `telemetry.intervalMs` | The time between two exports |
| `OTEL_SERVICE_NAME` | `telemetry.serviceName` | The name of the server in the data |
| `OTEL_RESOURCE_ATTRIBUTES` | `telemetry.attributes` | More attributes, such as `key=value,key=value` |
| `TENANT_ID` | `telemetry.attributes` | The attribute `tenant.id` |
| `NODE_ENV` | `telemetry.attributes` | The attribute `deployment.environment` |
| `OTEL_SDK_DISABLED` | `telemetry` | `true` turns the export off |
| `SENTRY_DSN` | `errorReports.dsn` | Secret. Where to send error reports |
| `SENTRY_ENV` | `errorReports.environment` | The environment in each report |
| `SENTRY_RELEASE` | `errorReports.release` | The release in each report |

### TypeScript variables without an effect

The start logs a warning for each one that is set.

<!-- ignored -->

| Variable | Reason |
| --- | --- |
| `PH_CONNECT_BASE_PATH` | The base path of a Connect site is fixed when the site is built. Set connect.app.basePath in its powerhouse.config.json |
| `DYNAMIC_MODEL_LOADING`, `PH_PACKAGES`, `PH_REGISTRY_PACKAGES` | This server never downloads packages. Run `ph-rs package add NAME --at-start` on this machine for each package, before the start |
| `PH_REGISTRY_URL` | This server never downloads packages. Only the package commands of `ph-rs` read it |
| `PH_DEFAULT_DRIVE_TYPE` | Declare drives in node.drives |
| `GATEWAY_ADAPTER`, `PH_HOST_VALIDATION`, `REACTOR_LEGACY_PROCESSOR_IDS`, `FEATURE_PLUGIN_HOST_ENABLED`, `FEATURE_UNIFORM_RUNNERS_ENABLED` | It configures a TypeScript component |
| `DOCUMENT_PERMISSION_CACHE_TTL_MS`, `WS_CREDENTIAL_RECHECK_INTERVAL_MS` | Permissions are not cached, and open subscriptions are checked every second |
| `REACTOR_DB_POOL_SIZE_WORKER`, `REACTOR_DB_POOL_SIZE_PROJECTION` | One pool serves every worker. Size it with REACTOR_DB_POOL_SIZE_HOST |
| `PH_CATCH_UP_PRIORITY` | Catch-up work shares the execution pool. Size it with REACTOR_WORKERS |
| `PH_WORKFLOWS_RUN_CONCURRENCY`, `PH_WORKFLOWS_RUN_QUEUE_DEPTH`, `PH_WORKFLOWS_TRIGGER_SLOTS`, `PH_WORKFLOWS_ADMIT_MAX_ELU`, `PH_WORKFLOWS_WORKER_MIN` | A piece has a worker for each call that runs. Limit runs with PH_WORKFLOWS_RUNS_IN_FLIGHT |
| `PH_WORKFLOWS_SINGLETON_OWNER` | Servers that share a store run each background work on one of them. See `node.instances` |
| `PH_WORKFLOWS_HOST_CALL_TIMEOUT_MS`, `PH_WORKFLOWS_ATTACHMENT_CACHE_BYTES`, `PH_WORKFLOWS_PIECE_INSTALL_TIMEOUT_MS`, `PH_WORKFLOWS_WORKER_COMPILE_CACHE`, `PH_WORKFLOWS_WORKER_CPU_PROF_DIR` | It tunes the TypeScript workflow runtime. workflowLimits holds the limits of this one |
| `PH_TELEMETRY`, `PH_TELEMETRY_DIR`, `PH_PROCESSOR_TIMING`, `PH_PROCESSOR_TIMING_WINDOW_MS`, `PH_PROCESSOR_TIMING_LOG_MS`, `PH_PROCESSOR_SLOW_BATCH_MS`, `PH_MEMORY_TELEMETRY`, `PH_MEMORY_TELEMETRY_CONSOLE`, `PH_MEMORY_TELEMETRY_CONSOLE_INTERVAL_MS`, `PH_MEMORY_TELEMETRY_FILE`, `PH_MEMORY_TELEMETRY_FILE_KEEP`, `PH_MEMORY_TELEMETRY_FILE_MAX_MB`, `PH_MEMORY_TELEMETRY_INTERVAL_MS`, `PH_MEMORY_TELEMETRY_OUTPUT`, `PH_MEMORY_TELEMETRY_RING`, `PH_MEMORY_TELEMETRY_WINDOW_MIN`, `PH_MEMORY_TELEMETRY_WORKERS`, `PH_HEAP_SNAPSHOT_DIR` | Use /metrics or PH_OTEL_ENDPOINT |
| `SENTRY_TRACES_SAMPLE_RATE`, `SENTRY_TRACING_ENABLED` | SENTRY_DSN reports errors only. TEMPO_ENDPOINT or PH_OTEL_ENDPOINT exports traces |
| `ENABLE_TRACING` | TEMPO_ENDPOINT or PH_OTEL_ENDPOINT alone turns traces on |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Set telemetry.sampleRatio in the --config file |
| `PYROSCOPE_APPLICATION_NAME`, `PYROSCOPE_HEAP_ENABLED`, `PYROSCOPE_PASSWORD`, `PYROSCOPE_SERVER_ADDRESS`, `PYROSCOPE_USER`, `PYROSCOPE_WALL_ENABLED` | This server has no profiler of its own. Attach an external one |
| `SKIP_DB_MIGRATIONS` | Database migrations always run at startup |
| `ADMIN_USERS` | It does not make anyone an administrator. Use ADMINS |
| `ALLOW_INSECURE_SKIP_CREDENTIAL_VERIFICATION` | Credentials are always verified. For development, approve your own identity with `ph-rs identity grant` |
| `PH_SECRETS_MASTER_KEY` | PH_WORKFLOWS_SECRETS_MASTER_KEY replaces it |
| `PH_PGLITE_IN_MEMORY`, `PH_PGLITE_FSYNC`, `PH_PGLITE_WORKERS`, `PH_PGLITE_WORKER_MEMORY_MB`, `PH_PGLITE_VACUUM_FULL`, `PH_PGLITE_VACUUM_FULL_ABOVE_MB`, `PH_PGLITE_VACUUM_FULL_MAX_DEFER_MS`, `PH_PGLITE_VACUUM_FULL_QUIET_MS`, `PGLITE_FLUSH_INTERVAL_MS`, `PH_MIGRATE_PGLITE`, `PH_FORCE_PG_VERSION` | This server stores documents in SQLite. PGlite only has the tables of packages, without settings |

<!-- /ignored -->

## Variables of `ph-rs`

| Variable | Commands | Purpose |
| --- | --- | --- |
| `PH_DATA_DIR` | Commands with `--data-dir` | The folder of the store and the keys |
| `PH_SWITCHBOARD_CONFIG` | `switchboard` and maintenance | As `--switchboard-config` |
| `PH_USER_DATA_DIR` | `run`, `dev`, `ps`, `stop` | As `--user-data` |
| `PH_OUTPUT_DATA_DIRS` | `run`, `dev` | The data folders of other hosts whose [outputs](operations.md#outputs-and-escapes-of-a-host-file) a host can read, separated as in `PATH` |
| `PORT` | `run`, `dev` | `0` takes a free port and keeps it when the app starts again |
| `PH_CONNECT_RENOWN_URL` | `login` | The Renown site to sign in with |
| `BROWSER` | `login` | The program that opens the sign-in page |
| `PH_ACCESS_TOKEN` | `keyframes` | Secret. The token for a running server |
| `PH_REGISTRY_URL` | `install`, `publish` and the other commands with a registry | The npm registry |
| `NPM_CONFIG_USERCONFIG` | The commands with a registry | Another file than `~/.npmrc` |
| `NPM_CONFIG_CACHE` | The commands that run npm | The folder of downloaded packages |
| `CI` | `publish` | With a value, a prerelease needs `--tag`, because the command does not ask |
| `PH_CONNECT_SHELL`, `PH_CONNECT_SHELL_SHA256` | `connect build`, `run`, `dev` | An archive of `ph-rs connect shell` and its digest |
| `PH_TS_SOURCE` | `connect`, `host` | A built checkout of Powerhouse in TypeScript |
| `PH_DESKTOP_SHELL` | `run HOST desktop` | An archive of the Powerhouse desktop shell |
| `PH_CARGO_PACKAGER` | `bundle` | The `cargo-packager` program |
| `TAURI_SIGNING_PRIVATE_KEY` | `bundle --sign-updates` | Secret. [The key for updates](desktop.md#keep-the-powerhouse-shell) |
| `APPLE_SIGNING_IDENTITY`, `APPLE_CERTIFICATE`, `APPLE_CERTIFICATE_PASSWORD`, `APPLE_API_KEY`, `APPLE_API_ISSUER`, `APPLE_API_KEY_PATH`, `APPLE_ID`, `APPLE_PASSWORD`, `APPLE_TEAM_ID` | `bundle`, `run HOST build` | Secret. [The certificate for macOS](desktop.md#sign-an-installer) and the access to the notary service |
| `PH_WINDOWS_SIGN_COMMAND` | `bundle`, `run HOST build` | [The command that signs](desktop.md#sign-an-installer) a file for Windows |
| `WRANGLER_SEND_METRICS` | `cloud` | `ph-rs` turns the usage statistics of `wrangler` off. `true` turns them on |
| `WASM_BINDGEN` | `connect` | The `wasm-bindgen` program |

## Variables of a desktop app

A window made with `ph-desktop` reads its options. On Linux it needs `DISPLAY` for an embedded web page. An app with [the Powerhouse shell](desktop.md#keep-the-powerhouse-shell) reads the variables of the server, except those that would change its address, its data, its keys or its sign-in. It logs a warning for each of those.

On macOS, `MallocSpaceEfficient=0` runs the app without [the setting that saves memory](desktop.md#memory-that-the-app-gives-back).

| Variable | Purpose |
| --- | --- |
| `DISPLAY` | The X11 display |
| `PH_NO_TELEMETRY`, `DO_NOT_TRACK` | A value other than `0` turns error reports off |

## Variables of the companion

`ph-extension-host` [runs code that needs Node beside a Worker](operations.md#run-code-that-needs-node-beside-a-worker).

| Variable | Purpose |
| --- | --- |
| `PH_EXTENSION_HOST_TOKEN` | Required. At least 32 characters, new for each start |
| `PH_EXTENSION_HOST_LISTEN` | The address for the server. The default is `127.0.0.1:8788` |
| `PH_EXTENSION_HOST_NODE` | The program of Node. The default is `node` |

## Bindings of the Worker

[A Switchboard in a Durable Object](worker.md) has no environment. It reads these bindings of its deployment, and each secret under the name of its variable above.

| Binding | Purpose |
| --- | --- |
| `SWITCHBOARD` | The namespace of the class `Switchboard` |
| `PH_CONFIG` | The settings as JSON, like the file below |
| `PH_SWITCHBOARD_PUBLIC_URL`, `ADMINS` | As the variables above. They win over `PH_CONFIG` |
| `PH_ATTACHMENTS` | The R2 bucket for the attachments and [the packages](worker.md#install-a-package) |
| `ASSETS` | The scripts of the explorer and [the files of the Connect site](worker.md#the-connect-site) |
| `LOADER` | Loads [the code of packages](worker.md#code-of-packages). Without it, a package has only its models |
| `COMPANION` | Leads to [the companion](worker.md#code-that-needs-node), for code that needs Node. The namespace of the class `Companion`, or a service |
| `PH_COMPANION_TOKEN` | Secret, only if `COMPANION` is a service. The token of this start of the companion |
| `PH_SWITCHBOARD_NAME` | The name of the object. The default is `switchboard` |
| `PH_SWITCHBOARD_OBJECTS` | [How many objects](worker.md#several-objects) are the server, from 1 to 32. The default is 1 |
| `PH_RETURN_TO` | [`ph-rs cloud rollback`](worker.md#update-it-and-go-back) sets it for a moment. Never set it by hand: the store goes back to this time, and newer edits are lost |

**A Worker reads only these variables of the sections above.** Each other one has no effect there. Use its setting in `PH_CONFIG` instead, if the column "In a Worker" below says that it works.

| Variables that a Worker reads | Purpose |
| --- | --- |
| `PH_SWITCHBOARD_PUBLIC_URL`, `ADMINS` | The address and the administrators |
| `PH_RENOWN_PRIVATE_KEY`, `PH_RENOWN_NEXT_PRIVATE_KEY`, `PH_ACCOUNT_CREDENTIAL` | The keys and the account of the server |
| `PH_WORKFLOWS_SECRETS_MASTER_KEY`, `PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY` | The keys of the vault |
| `PH_PRIVACY_DEPLOYMENT_SECRET` | The secret for [`privacy`](operations.md#erase-documents) |
| `PH_ATTACHMENT_URL_SIGNING_SECRET`, `PH_METRICS_TOKEN`, `VETRA_GATE_TOKEN` | Secrets of single parts. `attachments.signingSecretEnv`, `server.metricsTokenEnv` and `authorization.access.gateTokenEnv` can name other variables |
| `PH_OTEL_ENDPOINT`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `TEMPO_ENDPOINT` | The addresses for metrics and traces |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_SDK_DISABLED`, `TENANT_ID`, `NODE_ENV` | What the metrics and traces say, and how often |
| `SENTRY_DSN`, `SENTRY_ENV`, `SENTRY_RELEASE` | The error reports |

It also reads each variable that you name in `PH_CONFIG`, such as the key of an AI provider or a variable of a package.

## Settings file

The file of `ph-switchboard --config` is one JSON object. Every part is optional, and an unknown name stops the start. `NAME` stands for a name that you choose, and `[]` for each item of a list. An empty default means that nothing is set. If the server then uses a value of its own, the guide of that part names it. Relative paths start at the folder of the file.

`ph-rs --config` and the desktop apps take only the content of `node`. Without a value, `examples` is `true` there and `appName` is `"Powerhouse"` or the name of the app.

<!-- settings -->

### `node`

The store, the identity and the models. `ph-rs --config` and the desktop app read this object alone. See [storage, network and packages](operations.md#storage-network-and-packages), [several servers with one store](operations.md#several-servers-with-one-store), [job and model limits](operations.md#job-and-model-limits), [keyframes](operations.md#clean-up-keyframes) and [credential checks](operations.md#move-the-credential-checks-of-a-typescript-server).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `node.dataDir` | path | `".powerhouse"` | No meaning: the documents are in the database of the object | The folder of the store, the keys and the attachments. |
| `node.drives` | list of object |  | Works | Drives that the first start creates. |
| `node.drives[].slug` | text | Required | Works | The name in the address of the drive. One URL segment. |
| `node.drives[].id` | text |  | Works | Use the drive with this ID if it exists. A new drive gets another ID. |
| `node.drives[].projectHash` | object |  | Works | Derive the ID from the project folder. `true` also uses it as the slug, and `"id"` keeps the slug. |
| `node.drives[].documentType` | text |  | Works | The model of the drive, `powerhouse/reactor-drive` or `powerhouse/document-drive`. |
| `node.drives[].name` | text |  | Works | The title. The default is the slug. |
| `node.drives[].icon` | text |  | Works | An image file in the project, or its URL. |
| `node.drives[].preferredEditor` | text |  | Works | The ID of the editor that opens the drive. |
| `node.drives[].sharingType` | `public`, `private`, `shared` | `"public"` | Works | Who the drive is for, as Connect shows it. It gives no permission. |
| `node.drives[].availableOffline` | `true` or `false` | `true` | Works | Tell Connect to keep the drive in the browser. |
| `node.drives[].remote` | object |  | Works | The `/d/` link of a drive on another server, instead of a new drive. |
| `node.postgresEnv` | text |  | Refused: the documents are in the database of the object | Name of an environment variable containing a PostgreSQL URL. |
| `node.allowTypescriptDatabase` | `true` or `false` | `false` | No meaning: the documents are in the database of the object | Create the tables of this port in a database that holds a TypeScript reactor. The documents of that reactor stay unread. |
| `node.hypercore` | path |  | Refused: the documents are in the database of the object. Only a native server can keep a Hypercore | Exclusive append-only Hyperbee directory. Requires the Node reference adapter. |
| `node.memory` | `true` or `false` | `false` | Refused: the object always stores its documents. For a server that you can throw away, set another PH_SWITCHBOARD_NAME | Keep all documents in memory. They are gone after a stop. |
| `node.examples` | `true` or `false` | `false` | Works | Offer the `lab/*` example models of the tutorials. |
| `node.systemModels` | `true` or `false` | `true` | Works | Offer the models of drives and groups. |
| `node.documentDrive` | `true` or `false` | `false` | Works | Opt in to the drive that TypeScript's `client.drives.create` and Connect make. It takes the GraphQL name of the example drive. |
| `node.packages` | list of path |  | Refused: a Worker has no files. Upload the package to the server instead | Manifests of the model packages to load, `powerhouse.json`. |
| `node.catalog` | list of object |  | Refused: a Worker has no files. Upload the package to the server instead | Optional, operator-approved manifests that are available on demand. |
| `node.catalog[].manifest` | path | Required | Refused: a Worker has no files. Upload the package to the server instead | The `powerhouse.json` of the package. |
| `node.catalog[].registryUrl` | text | `"ph+local://approved"` | Refused: a Worker has no files. Upload the package to the server instead | The registry that the package came from. |
| `node.catalog[].version` | text |  | Refused: a Worker has no files. Upload the package to the server instead | The version to expect. |
| `node.catalog[].digest` | text |  | Refused: a Worker has no files. Upload the package to the server instead | The digest to expect. Another package is refused. |
| `node.strictModels` | `true` or `false` | `false` | Works | Refuse to start when stored documents need a model that is missing, or that changed in a way that can change stored results. |
| `node.identityStore` | `file`, `store` |  | No meaning: the identity is always in the database of the object | Where the server keeps its account, its owner and the credentials that it accepts. Without this setting, they are files in `dataDir`. The signing key and the key of the workflow secrets never get into the store. |
| `node.actor` | text |  | Works | The account that the application key acts for. Without proof of a sign-in, other peers do not accept it. |
| `node.appName` | text | `"Switchboard"` | Works | The name of this program in the credential of a sign-in. |
| `node.chainId` | number | `1` | Works | The chain of the accounts, as in `eip155:1`. |
| `node.networkId` | text | `"eip155"` | Works | The namespace of the chain. |
| `node.instances` | `one`, `many` |  | No meaning: one object does all the work | How many servers use the store at the same time. With `many`, several servers with the same settings share one PostgreSQL database. |
| `node.role` | `all`, `requests`, `background` |  | No meaning: one object does all the work | What this server does among several ones. `requests` leaves the background work to the others, and `background` does only that. |
| `node.leaseMs` | number | `30000` | No meaning: only the object can write | How long the store stays reserved after a process stops without a release. |
| `node.rebuild` | `true` or `false` | `false` | Refused: the object starts again after each sleep, and would do this each time | Apply the stored operations of every document again at each start. |
| `node.renown` | object |  | Works | The remote service that confirms credentials. |
| `node.renown.source` | `rest`, `switchboard` | Required | Works | The kind of service: its REST interface, or the graph of a Switchboard. |
| `node.renown.url` | text | Required | Works | The address of the service. |
| `node.renown.cacheTtlMs` | number | `60000` | Works | How long an answer counts before the server asks again. |
| `node.renown.cacheEntries` | number | `10000` | Works | The most answers to keep. The oldest one that nobody uses goes first. Must be above the number of accounts that are connected at once, each counted once per app, because the server refuses further ones. |
| `node.renownDirectory` | object |  | Works | Opt into hosting the SDK's credential and profile API on this node. |
| `node.renownDirectory.chainId` | number | Required | Works | The chain of the accounts. |
| `node.renownDirectory.accounts` | list of text | Required | Works | The addresses that may sign in. |
| `node.issuedCredentials` | list of path |  | Refused: a Worker has no files. It takes its own credential from the secret PH_ACCOUNT_CREDENTIAL | Files with signed credentials, for operations of earlier signers. |
| `node.requireCredentials` | `true` or `false` | `false` | Works | Refuse an operation without a credential of its signer. |
| `node.withholdUninitialized` | `true` or `false` | `false` | Works | Hide documents without permissions of their own from readers who are not administrators. |
| `node.protocol` | object |  | Works | The replay rules. All peers of a drive need the same ones. |
| `node.protocol.featureFlags` | object |  | Works | Without this object the first four flags are on. In an object, a missing flag is off. |
| `node.protocol.featureFlags.documentDecisions` | `true` or `false` |  | Works | Decide about each operation from the rules in its document. |
| `node.protocol.featureFlags.authEnforcement` | `true` or `false` |  | Works | Refuse operations that the permissions of a document do not allow. |
| `node.protocol.featureFlags.authGroups` | `true` or `false` |  | Works | Use group documents in permissions. |
| `node.protocol.featureFlags.authConditions` | `true` or `false` |  | Works | Use conditions in permissions. |
| `node.protocol.featureFlags.undoV3` | `true` or `false` |  | Works | The undo of base reducer 3. Only `true` is supported. |
| `node.protocol.createSignaturePolicy` | text |  | Works | The signature that a new document needs. Only `v2-required` is supported. |
| `node.protocol.unsupportedStoredDocuments` | text |  | Works | What to do with stored documents of an older protocol. Only `refuse` is supported. |
| `node.keyframes` | object |  | Works | How often to keep a snapshot in the history of a document. |
| `node.keyframes.default` | object |  | Works | The rule for every document type. |
| `node.keyframes.default.interval` | number |  | Works | Operations between two keyframes. 10 when nothing sets it. |
| `node.keyframes.default.keep` | number |  | Works | The number of newest keyframes to keep. `null` keeps all. |
| `node.keyframes.types` | object by name |  | Works | Other rules by document type. |
| `node.keyframes.types.NAME.interval` | number |  | Works | Operations between two keyframes. 10 when nothing sets it. |
| `node.keyframes.types.NAME.keep` | number |  | Works | The number of newest keyframes to keep. `null` keeps all. |
| `node.workers` | number |  | No meaning: an object has one thread | The most reducers at the same time, from 0 to 256. The default follows the number of processors, from 2 to 8. |
| `node.projectionWorker` | `true` or `false` | `false` | No meaning: an object has one thread | Update the read models in a separate task. |
| `node.postgresConnections` | number |  | No meaning: the documents are in the database of the object | Most PostgreSQL connections this process may hold. |
| `node.postgresAcquireTimeoutMs` | number |  | No meaning: the documents are in the database of the object | Longest wait for a free PostgreSQL connection. |
| `node.maxRewind` | number |  | Works | Refuse a late edit that would reorder more operations than this. |
| `node.limits` | object |  | Works | What one job can hold, and how many jobs can wait. |
| `node.limits.maxActions` | number |  | Works | Actions in one job. |
| `node.limits.maxJobBytes` | number |  | Works | The actions of one job as JSON. |
| `node.limits.maxImportBytes` | number |  | Works | The unpacked size of a document file that the host imports. The other limits of a job do not count for it. |
| `node.limits.maxStateBytes` | number |  | Works | The `global` and `local` state of one document: the bytes of its JSON, with 32 more for each value and 320 for each object. The state and an edit of it can have half as much again together. No limit if absent, except on a Worker. The nodes of a `powerhouse/document-drive` do not count. |
| `node.limits.maxQueuedJobs` | number |  | Works | Jobs that can wait for one document. |
| `node.limits.maxRetries` | number |  | Works | Runs of a job after a failure that can go away, such as a model process that ended. |
| `node.limits.readSeconds` | number |  | Works | The wait for a job, or for a write that a read asks for. |
| `node.modelLimits` | object |  | Works | Limits of the code of model packages. |
| `node.modelLimits.callSeconds` | number |  | Works | One call of a reducer, a validator or an upgrade. |
| `node.modelLimits.workerMemoryMb` | number |  | Works | The heap of the model in MiB. |
| `node.modelLimits.maxMessageBytes` | number |  | Works | One message between the server and the model, in each direction. It holds the state of the document. |
| `node.modelLimits.packages` | object by name |  | Works | Other limits by package name. |
| `node.modelLimits.packages.NAME.callSeconds` | number |  | Works | As `callSeconds` above, for this package. |
| `node.modelLimits.packages.NAME.workerMemoryMb` | number |  | Works | As `workerMemoryMb` above, for this package. |
| `node.modelLimits.packages.NAME.maxMessageBytes` | number |  | Works | As `maxMessageBytes` above, for this package. |
| `node.jobRetentionDays` | number | `7` | Works | Days to keep the receipt of a finished job. 0 keeps every receipt. |
| `node.channelRetentionDays` | number | `90` | Works | Days to keep the channel of a client that does not synchronize any more. A client that returns later gets the history of its drive again. 0 keeps every channel. |
| `node.channelCacheMinutes` | number | `10` | Works | Minutes to remember the documents of a client after its last exchange. Its next exchange after that reads the whole drive once. A smaller number needs less memory when many clients come and go. Only a server uses it. |
| `node.stateCacheMb` | number | `32` | Works | Megabytes of memory for the document states that wait for the processors of packages. A larger number helps when a processor is slower than the edits of large documents. With 0 the server builds every state from the store. |
| `node.recordCacheMb` | number |  | Works | Megabytes of memory for the records of the store that this server uses again and again. Only the server that has the writer lease keeps them. With 0 the server reads every record from the store. Without this setting it is 32, or 4 in a desktop app. |

### `server`

The HTTP server. See [addresses, browsers and proxies](operations.md#addresses-browsers-and-proxies), [request limits](operations.md#request-limits) and [the settings of a Connect site](connect.md#change-the-settings-of-one-deployment).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `server.connect` | object |  | Works | A public Connect site. GraphiQL remains available at /explorer. |
| `server.connect.bundle` | path |  | Works | The ZIP of the site. The command line or the environment can name it for the other settings. |
| `server.connect.sha256` | text |  | Works | The digest that the ZIP must have. |
| `server.connect.settings` | JSON |  | Works | Changes to the public `powerhouse.config.json` of the site for this deployment, in the shape of the whole file. |
| `server.connect.contentSecurityPolicy` | JSON |  | Works | The Content-Security-Policy of the pages. An object adds sources to the default, a text replaces it and `false` turns it off. |
| `server.host` | IP address | `"127.0.0.1"` | No meaning: the platform has the address | The address to listen on. |
| `server.port` | number | `4001` | No meaning: the platform has the address | The port to listen on. 0 takes a free one. |
| `server.allowPublicOpen` | `true` or `false` | `false` | Works | Accept the policy `OPEN` on a network address. Everybody who reaches it can then read and write. |
| `server.publicUrl` | text |  | Works | The origin that clients use, such as `https://docs.example.org`. |
| `server.syncUrl` | text |  | Works | The address of another server with the same store, for sync, such as `https://sync.example.org`. Drive links send TypeScript clients there. A platform with a small limit for requests needs it. |
| `server.trustForwardedHeaders` | `true` or `false` | `false` | No meaning: the Worker in front always writes these headers itself | Take the client address, host and protocol from the headers of a proxy. |
| `server.clientAddressHeader` | text |  | No meaning: the Worker in front always writes the address itself | The header in which that proxy writes the address of the client, such as `Fly-Client-IP`. Without it, this is the last address in `X-Forwarded-For`. |
| `server.origins` | list of text |  | Works | Origins of the web pages that can use this server, or `*` for all. |
| `server.allowedHosts` | list of text |  | Works | More host names that requests can use, or `*` for all. |
| `server.modelGraphs` | `true` or `false` | `true` | Works | Serve a GraphQL schema for each document model. |
| `server.driveNodes` | `true` or `false` | `false` | Works | Serve drives as paged trees at `/graphql/reactor-drive-nodes`. |
| `server.metrics` | `true` or `false` | `true` | Works | Serve `/metrics`. |
| `server.metricsTokenEnv` | text |  | Works | The variable with a token that can read `/metrics` and nothing else. The default is `PH_METRICS_TOKEN`, which can be missing. |
| `server.runDueTokenEnv` | text |  | No meaning: the alarm of the object starts the background work | The variable with the token of `/operator/run-due`, for a server with `node.role` `requests`. The default is `PH_RUN_DUE_TOKEN`. Without it, the server does not have this route. A server with another role never has it. |
| `server.metricsAddress` | IP address with port |  | Refused: a Worker has no other address. Use /metrics with server.metricsTokenEnv | Another listener that only serves `/metrics`. |
| `server.inspection` | `true` or `false` | `true` | Works | Serve the read-only integrity and progress graph. |
| `server.inspectionAdmin` | `true` or `false` | `false` | Works | Also serve the inspection calls that change something. They need a listed administrator. |
| `server.inspectionCallsPerMinute` | number | `6` | Works | Integrity checks that one caller may start in a minute. They come back one after the other, and the error `TOO_MANY_REQUESTS` has the time to wait in `retryAfterMs`. Operators have no limit. |
| `server.drainSeconds` | number | `30` | No meaning: the platform ends the object without a word | How long a stop waits for requests in progress. |
| `server.requestSeconds` | number | `60` | Works | The time for a response to start. |
| `server.leaseWaitMs` | number |  | No meaning: only the object can write | How long a start waits for another server that has the store. 0 does not wait. The default is 5 seconds more than `node.leaseMs`, so that one start after a crash succeeds. |
| `server.limits` | object |  | Works | What one client can ask for. |
| `server.limits.platform` | `vercel` |  | No meaning: a Worker has the limits of its own platform | The platform that runs this server. `vercel` accepts requests of at most 4.4 MB, so `maxBodyBytes` and `routeBodyBytes` cannot be higher, and the server streams larger answers. |
| `server.limits.maxBodyBytes` | number | `52428800` | Works | The largest request body. |
| `server.limits.routeBodyBytes` | number by name |  | Works | Other body limits by GraphQL path without the mount prefix, for instance `/graphql/r` for sync pushes. |
| `server.limits.maxPushOperations` | number | `100000` | Works | The most operations in one sync push. |
| `server.limits.maxMessageBytes` | number | `52428800` | Works | The largest WebSocket message. |
| `server.limits.maxParsedBytes` | number |  | No meaning: the room of a Worker belongs to its memory | The memory for the values of all requests that run at the same time, as an estimate. One caller can have half of it. Others wait for a place. The values of all GraphQL answers have as much again. One answer can have half of it, and at least 20 MiB. Without it, this is 16 times the largest request, and at least 256 MiB. |
| `server.limits.maxConnections` | number | `1024` | Works | Open connections, including WebSocket and event streams. |
| `server.limits.headerSeconds` | number | `60` | No meaning: the platform has the connections | How long a connection may wait for a complete request header. |
| `server.limits.connectionSeconds` | number |  | No meaning: the platform has the connections | How long one WebSocket or event stream of a subscription stays open. Then the server ends it, and the client opens it again. Set it below the longest time that the platform gives to a request. Without it there is no such end. |
| `server.limits.maxSubscriptions` | number | `256` | Works | Running operations on one WebSocket, and open subscriptions of package subgraphs for one caller. |
| `server.limits.maxPackageSubscriptions` | number | `1024` | Works | Open subscriptions of package subgraphs, for all clients together. |
| `server.limits.maxRunningQueries` | number | `64` | Works | Running queries and mutations of one caller. Others wait in line. |
| `server.limits.maxQueryCost` | number | `1000000` | Works | Estimated work in one operation. |
| `server.prefix` | text |  | Works | The path below which all routes are, such as `/api`. |

### `authorization`

Who can use the server. See [choose the trust boundary](operations.md#choose-the-trust-boundary).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `authorization.access` | object |  | Works | Ask an external service who can use this server. |
| `authorization.access.mode` | `open`, `licensed` | `"open"` | Works | `licensed` asks a gate service about each caller. |
| `authorization.access.gateUrl` | text |  | Works | The address of the gate service. `licensed` needs it. |
| `authorization.access.gateTokenEnv` | text | `"VETRA_GATE_TOKEN"` | Works | The variable with the token for the gate service. |
| `authorization.access.appId` | text |  | Works | The ID of this application at the gate service. |
| `authorization.access.graceMs` | number | `86400000` | Works | How long an earlier answer counts while the gate service does not answer. |
| `authorization.access.cacheEntries` | number | `10000` | Works | The most answers to keep. The oldest one that nobody uses goes first. Must be above the number of accounts that the server checks at the same moment, because it refuses further ones. |
| `authorization.requireAuthenticatedCaller` | `true` or `false` | `false` | Works | Refuse every request without a valid token. |
| `authorization.requireAuthenticatedCallerExemptPaths` | list of text |  | Works | Exact paths that need no token then. |
| `authorization.purgeAuthorities` | list of text |  | Works | The `did:key` of each server whose purge messages this one follows. A purge cannot be undone. The apps of people need no such list. |
| `authorization.policy` | `OPEN`, `ADMIN_ONLY`, `DOCUMENT_PERMISSIONS` | `"OPEN"` | Works | `OPEN` checks nobody, `ADMIN_ONLY` accepts the administrators, and `DOCUMENT_PERMISSIONS` follows the grants of each document. |
| `authorization.admins` | list of text |  | Works | The addresses of the administrators. |
| `authorization.protectedByDefault` | `true` or `false` | `true` | Works | Refuse callers without a grant on documents that have no permissions of their own. |
| `authorization.audience` | text |  | Works | The name that every token must have as its audience. Without it, a token without an audience is accepted too, because Connect sends none. |
| `authorization.maxTokenSeconds` | number | `604800` | Works | The longest time that a token can still be valid. |
| `authorization.ownerClaim` | `true` or `false` | `false` | Refused: the first stranger who signs in would own the server. Name the administrators in authorization.admins | The first verified account becomes the administrator of a server that has none. Only on a loopback address. |
| `authorization.offlineCredentials` | `true` or `false` | `false` | Refused: it needs a server that only this computer reaches | Keep credentials that Renown confirmed, and accept them until their own end while it does not answer. Only on a loopback address. |

### `attachments`

The files of documents. See [attachment limits](operations.md#attachment-limits) and [direct S3 uploads](operations.md#direct-s3-uploads).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `attachments.enabled` | `true` or `false` | `true` | Works | Store and serve files. |
| `attachments.bucket` | text |  | Refused: the files are in the R2 bucket with the binding PH_ATTACHMENTS | The S3 bucket for the files. |
| `attachments.s3` | object |  | Refused: the files are in the R2 bucket with the binding PH_ATTACHMENTS | Let clients upload to S3 directly. |
| `attachments.s3.endpoint` | text | Required | Refused: the files are in the R2 bucket with the binding PH_ATTACHMENTS | The address of the S3 service. |
| `attachments.s3.region` | text | Required | Refused: the files are in the R2 bucket with the binding PH_ATTACHMENTS | The region of the bucket. |
| `attachments.s3.prefix` | text | `"attachments"` | Refused: the files are in the R2 bucket with the binding PH_ATTACHMENTS | The start of each object name. |
| `attachments.s3.forcePathStyle` | `true` or `false` | `false` | Refused: the files are in the R2 bucket with the binding PH_ATTACHMENTS | Put the bucket in the path and not in the host name. |
| `attachments.directory` | path |  | Refused: the files are in the R2 bucket with the binding PH_ATTACHMENTS | The folder for the files. The default is `attachments` in `node.dataDir`. |
| `attachments.maxBytes` | number | `268435456` | Works | The largest file. |
| `attachments.signingSecretEnv` | text | `"PH_ATTACHMENT_URL_SIGNING_SECRET"` | Works | The variable with the secret that signs download links, at least 32 characters. |
| `attachments.downloadTtlSeconds` | number | `300` | Works | The longest time that a download link works, and the time of a link for a client that asks for none. No link works longer than seven days. |
| `attachments.reservationTtlSeconds` | number | `3600` | Works | How long an upload can take to start or, with S3, to finish. |
| `attachments.maxOpenReservations` | number | `1000` | Works | Reservations that one account can have open. 0 turns the limit off. |
| `attachments.maxAccountBytes` | number | `0` | Works | Bytes that one account can store. 0 turns the limit off. |
| `attachments.maxAnonymousBytes` | number | `1073741824` | Works | Bytes that all callers without an account can store together on an `OPEN` server. 0 turns the limit off. |
| `attachments.maxTotalBytes` | number | `0` | Works | Bytes of all files together. 0 turns the limit off. |
| `attachments.uploadMemoryMb` | number | `80` | No meaning: a Worker keeps at most one part of a file in memory for each upload | Megabytes of memory that all uploads through this server to a bucket share, at least 10. With more, more of them go on at the same time. Up to 40 more are for the last ones that go on when it is full. |
| `attachments.unusedDays` | number | `0` | Works | Remove a file after this many days without a document that uses it. 0 keeps every file. |

### `privacy`

The graph that erases documents. It is off without this object, and needs an administrator. See [an erasure that does not finish](operations.md#an-erasure-that-does-not-finish).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `privacy.maxPurgeOperations` | number | `200000` | Works | The most operations that one purge removes without `allowLarge`. |
| `privacy.intervalMs` | number | `60000` | Works | The time between two steps of an open request. |
| `privacy.markerGraceMs` | number | `604800000` | Works | How long an erasure waits for peers that did not confirm it. |
| `privacy.deadlineMs` | number | `2592000000` | Works | The time for a request, if the request names none. |
| `privacy.purgeTimeoutMs` | number | `900000` | Works | The time for the purge of one document. |

### `mcp`

The tools for MCP clients at `/mcp`, which a server has unless this is `false`. `true` takes the defaults of an absent setting. See [MCP tools](operations.md#mcp-tools).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `mcp.allowWrites` | `true` or `false` |  | Works | Offer the tools that change documents. A server that leaves this out offers them only on a loopback address. |
| `mcp.allowDelete` | `true` or `false` |  | Works | `false` leaves out the tools that delete. Otherwise they follow `allowWrites`. |
| `mcp.allowedActionTypes` | list of text |  | Works | Only these action types, if set. |
| `mcp.allowedHosts` | list of text |  | Works | More host names for `/mcp` alone. |

### `analytics`

The analytics graph and the `analyticsStore` of packages, which a server has unless this is false. `true` also adds a `Count` row for each document, which TypeScript does not have. Value: `true` or `false`. See [analytics](operations.md#analytics).

### `ai`

The gateway to a language model. It is off without this object. See [additional services](operations.md#additional-services).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `ai.defaultModel` | text |  | Works | The model for a request that names none. The gateway needs it. |
| `ai.upstreamUrl` | text | `"https://openrouter.ai/api/v1"` | Works | The address of a service with the interface of OpenRouter. |
| `ai.appTitle` | text | `"Powerhouse"` | Works | The name of this application for that service. |
| `ai.appUrl` | text | `"https://powerhouse.inc"` | Works | The site of this application for that service. |
| `ai.maxOutputTokens` | number | `4096` | Works | The most tokens in one answer. |
| `ai.providerSeconds` | number | `300` | Works | The longest time in which the service sends nothing, in seconds. An answer that is not streamed comes only when the model has finished, so a slow model needs more. From 1 to 3,600. |
| `ai.allowWithoutAuth` | `true` or `false` | `false` | Refused: it needs a server that only this computer reaches | Offer the gateway on an `OPEN` server too. Everybody who reaches it can then use and change the key, so it needs a loopback address. |
| `ai.demoKeyFile` | path |  | Refused: a Worker has no files. Give it the key as a secret, and set `ai.demoKeyEnv` to the name of this secret | A file with a key that an operator can take over. |
| `ai.demoKeyEnv` | text |  | Works | The name of the variable with such a key. It is for a server without files, and wins over `demoKeyFile`. |

### `telemetry`

Send metrics and traces to an OpenTelemetry collector. It is off without this object. See [metrics, traces and error reports](operations.md#metrics-traces-and-error-reports).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `telemetry.endpoint` | text | `"http://127.0.0.1:4318"` | Works | Collector base URL. Per-signal OTLP paths are appended here. |
| `telemetry.tracesEndpoint` | text |  | Works | The full URL for traces, if they go to another collector. |
| `telemetry.metrics` | `true` or `false` | `true` | Works | False sends traces only. |
| `telemetry.serviceName` | text | `"switchboard"` | Works | The name of this server in the exported data. |
| `telemetry.intervalMs` | number | `5000` | Works | The time between two exports of metrics. |
| `telemetry.timeoutMs` | number | `3000` | Works | The time for one export. |
| `telemetry.sampleRatio` | number | `1.0` | Works | The part of the traces to send, from 0 to 1. |
| `telemetry.trustCallers` | `true` or `false` | `false` | Works | Whether the caller of a request decides if its trace is sent, with the flag of its `traceparent`. Set it only if every request comes through a proxy of yours that sets this header. Without it, `sampleRatio` decides. |
| `telemetry.attributes` | text by name |  | Works | Describe this server in all exported data, such as `tenant.id`. |

### `errorReports`

Report failures to a service that understands the Sentry protocol. See [metrics, traces and error reports](operations.md#metrics-traces-and-error-reports).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `errorReports.dsn` | text |  | Works | Where to send events. It has a key, so do not log it. |
| `errorReports.environment` | text |  | Works | The environment in each report, such as `production`. |
| `errorReports.release` | text |  | Works | The release in each report. |

### `hostPlugins`

The lifecycle plugins to run, in this order. Without a list, all plugins of the packages run. Value: list of object. See [lifecycle plugins](packages.md#mount-a-lifecycle-plugin). In a Worker: Refused: it needs a process of Node, which a Worker has only with `extensions.companion`.

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `hostPlugins[].module` | text | Required | Refused: it needs a process of Node, which a Worker has only with `extensions.companion` | The name of the plugin module. |
| `hostPlugins[].config` | object |  | Refused: it needs a process of Node, which a Worker has only with `extensions.companion` | The settings of the plugin. |

### `extensionDatabases`

The variable with the PostgreSQL URL for the tables of a package, by package name. The code of the package can read this URL, but not in a Worker. Value: text by name.

### `extensionDatabase`

The variable with the PostgreSQL URL for the tables of all packages that `extensionDatabases` does not name. Value: text. See [the tables of packages](operations.md#store-the-tables-of-packages).

### `extensionEnvironment`

The variables of this server that the code of a package can read, by package name. This holds names, never values. Value: list of text by name. See [variables for a package](operations.md#give-variables-to-a-package).

### `extensionNetwork`

The hosts that the code of a package may reach, by package name, such as `api.example.com` or `*.example.com`. An empty list permits none. A package without a list reaches each host that the server can, and in a Worker each public one. A native server refuses the usual requests of Node, but the code can go around this. An isolate of a Worker cannot. Value: list of text by name. See [the network of a package](operations.md#limit-the-network-of-a-package).

### `strictExtensions`

Stop the start when a package subgraph fails. Without it the server leaves such a subgraph out. Value: `true` or `false`. Default: `false`.

### `extensions`

Where the code of packages runs in a Worker. See [code that needs Node](operations.md#run-code-that-needs-node-beside-a-worker).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `extensions.companion` | `true`, `false` or `"always"` | `false` | Works | Run the code that needs Node itself, and the host plugins, in a companion, which is another program with Node beside the Worker. Without it, a Worker refuses such code. It runs only while something calls it. With `"always"`, the plugins also run in between. Only a server in a Worker reads this. |

### `extensionLimits`

Limits of each process of package code. See [limits of package code](operations.md#limit-the-code-of-packages).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `extensionLimits.callSeconds` | number |  | Works | One call of a resolver, a route, a hook or a piece, or one run of a job. |
| `extensionLimits.processorSeconds` | number |  | Works | One operation in a processor. |
| `extensionLimits.workerMemoryMb` | number |  | No meaning: the platform gives 128 MB to each part of a package. This counts only for a companion, see `extensions.companion` | The JavaScript heap for each export of a package in MiB. |
| `extensionLimits.maxMessageBytes` | number |  | Works | One message between the server and the process, in each direction. |
| `extensionLimits.idleSeconds` | number |  | No meaning: the platform ends an idle part of a package | How long a process without work stays. 300 by default, and `0` keeps each process. The next call starts it again. |

### `workflows`

Workflow definitions that this server runs. Value: list of object. See [the first workflow](operations.md#run-the-first-workflow).

### `workflowRuntime`

Run workflows, also before there is a definition. `false` refuses the workflows of the settings. Workflows need an administrator. Value: `true` or `false`.

### `workflowDocuments`

Also run the published version of each `powerhouse/workflow` document. Otherwise a server only stores and syncs these documents. `workflowRuntime: false` wins. Value: `true` or `false`. Default: `false`.

### `workflowOauth`

OAuth applications and connections for workflow pieces. See [the sign-in of a connection document](operations.md#sign-in-with-oauth2).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `workflowOauth.apps` | list of object | Required | Works | The OAuth applications. |
| `workflowOauth.apps[].id` | text | Required | Works | The name of the app. Connections use it. |
| `workflowOauth.apps[].clients` | object |  | Works | The clients of the app at its provider. An app needs one of them or a relay. |
| `workflowOauth.apps[].clients.desktop` | path |  | Works | The JSON file of the client for a sign-in on this computer. In a Worker, the name of a secret that has this JSON. |
| `workflowOauth.apps[].clients.web` | path |  | Works | The JSON file of the client for any other sign-in. In a Worker, the name of a secret that has this JSON. |
| `workflowOauth.apps[].relay` | object |  | Works | A service that signs in for this app and keeps its secret. |
| `workflowOauth.apps[].relay.clientId` | text | Required | Works | The ID of the client that the relay has at the provider. |
| `workflowOauth.apps[].relay.redirectUri` | text | Required | Works | Where the provider sends the browser: an address of the relay, with HTTPS. |
| `workflowOauth.apps[].relay.tokenUrl` | text | Required | Works | Where the relay gives out and refreshes the tokens, with HTTPS. |
| `workflowOauth.apps[].tokenHosts` | list of text |  | Works | Where the secret of a client may go for a connection document, as `host` or `host:port`. Somebody who edits such a document can choose another provider, and the provider can take its host from the document. |
| `workflowOauth.connections` | list of object | Required | Works | The connections that an account can authorize. |
| `workflowOauth.connections[].id` | text | Required | Works | The ID that a step or trigger has as its `connectionId`. |
| `workflowOauth.connections[].name` | text | Required | Works | The name that an editor shows. |
| `workflowOauth.connections[].workflowId` | text | Required | Works | The workflow that may use the connection. |
| `workflowOauth.connections[].sharedWorkflowIds` | list of text |  | Works | More workflows that may use it, with the same sign-in. |
| `workflowOauth.connections[].connectorId` | text | Required | Works | The name of the piece that gets the token. |
| `workflowOauth.connections[].appId` | text | Required | Works | The app that signs in. |
| `workflowOauth.connections[].authUrl` | text | Required | Works | Where a person signs in. `{shop}` stands for the field `shop` of `config`. |
| `workflowOauth.connections[].tokenUrl` | text | Required | Works | Where the server gets and refreshes the tokens. It can also have fields of `config`. |
| `workflowOauth.connections[].config` | object |  | Works | The fields of the connection, such as the name of a shop. The piece gets them as `auth.props`. Do not put a secret here. |
| `workflowOauth.connections[].scopes` | list of text |  | Works | The scopes to ask for. The provider must grant all of them. |
| `workflowOauth.connections[].prompt` | text |  | Works | The `prompt` of the sign-in. `omit` sends none. The default is `consent`. |
| `workflowOauth.connections[].basicAuth` | `true` or `false` | `false` | Works | Send the client ID and its secret in the `Authorization` header. |
| `workflowOauth.connections[].issuer` | text |  | Works | Providers using a shared callback can supply the issuer response parameter. Require an exact match when an issuer is configured. |

### `workflowSecrets`

The other workflows that may use a secret, by the reference of the secret. The workflow that the secret was created for always may. Value: list of text by name. See [share a secret or a connection](operations.md#share-a-secret-or-a-connection).

### `workflowAccess`

What each workflow can use, by workflow ID. See [pieces of packages](packages.md#use-a-published-workflow-piece).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `workflowAccess.NAME.connectionId` | text |  | Works | The connection that the pieces of the workflow can use. |
| `workflowAccess.NAME.write` | `true` or `false` | `false` | Works | Let the pieces change documents. |
| `workflowAccess.NAME.indexes` | list of text |  | Works | The package routes that the pieces can query. |

### `workflowLimits`

Limits of workflow runs. See [workflow limits](operations.md#workflow-limits-and-addresses).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `workflowLimits.leaseMs` | number | `60000` | Works | How long a run stays reserved after its server stops. |
| `workflowLimits.maxParallel` | number | `16` | Works | Runs executing at once, over all workflows of the store. One server executes them, so more servers do not add places. |
| `workflowLimits.maxQueued` | number | `1024` | Works | Runs in the line, over all workflows. A run that waits for a person, a delay or its next attempt is not in the line. |
| `workflowLimits.maxQueuedPerWorkflow` | number | `100` | Works | More queued runs of one workflow are recorded as cancelled. |
| `workflowLimits.refusedBytes` | number | `67108864` | Works | The size of the payloads of refused runs that the history keeps for each workflow. The oldest go first, and their runs stay in the list. |
| `workflowLimits.inputBytes` | number | `1048576` | Works | The largest input of a run. The input of a step can have this size or that of `outputBytes`, if that is larger. |
| `workflowLimits.outputBytes` | number | `1048576` | Works | The largest output of a step. A step with a larger one fails with `OutputLimit`. |
| `workflowLimits.journalBytes` | number | `134217728` | Works | The size of the step records of one run at which its loops stop. The steps outside loops can use as much again. |
| `workflowLimits.recordBytes` | number | `268435456` | Works | The size of the step records that all running runs have in memory together. A run waits before its next step while the others leave no room. If all of them wait, the one that began first goes on. |
| `workflowLimits.fileBytes` | number | `8388608` | Works | The largest file of a piece. |
| `workflowLimits.maxSteps` | number | `100000` | Works | The number of step records of one run at which its loops stop. |
| `workflowLimits.stepTimeoutMs` | number | `30000` | Works | The time for a step that sets none. |
| `workflowLimits.webhookTimeoutMs` | number | `30000` | Works | How long a synchronous webhook or resume request is held. |
| `workflowLimits.pollIntervalMs` | number | `60000` | Works | The time between two polls of a trigger. |
| `workflowLimits.webhookReconcileMs` | number | `900000` | Works | Webhook triggers also poll, to find deliveries their sender dropped. |
| `workflowLimits.retentionDays` | number | `30` | Works | Days to keep a finished run. `null` keeps every run. |
| `workflowLimits.allowAddresses` | list of text |  | No meaning: a Worker refuses each private address | Private addresses every piece may connect to, as IPs or CIDR ranges. |
| `workflowLimits.workerMemoryMb` | number |  | No meaning: the platform gives 128 MB to each part of a package. This counts only for a companion, see `extensions.companion` | JavaScript heap of each piece worker. One that uses more than 80 % of it after a call is replaced before the next call. |
| `workflowLimits.workerMaxRequests` | number | `1000` | Works | The calls after which a piece worker is replaced. |

### `peers`

Other servers to synchronize with. Value: list of object. See [synchronize with a server that keeps running](operations.md#synchronize-with-a-server-that-keeps-running).

| Setting | Value | Default | In a Worker | Purpose |
| --- | --- | --- | --- | --- |
| `peers[].id` | text | Required | Works | A name for this connection. Use a new one when the address changes. |
| `peers[].url` | text | Required | Works | The GraphQL address of the peer, or the `/d/` link of its drive. |
| `peers[].drive` | text | Required | Works | The ID of the drive. |
| `peers[].branch` | text | `"main"` | Works | The branch to synchronize. |
| `peers[].documents` | list of text |  | Works | Only these documents. An empty list is the whole drive. |
| `peers[].scopes` | list of text |  | Works | Empty selects all authorized operation scopes, as on the TS wire. |
| `peers[].authenticated` | `true` or `false` | `false` | Works | Send a token of this server. |
| `peers[].audience` | text |  | Works | The audience of that token. |
| `peers[].attachments` | `off`, `download`, `auto` | `"auto"` | Works | Which files to exchange. |
| `peers[].intervalMs` | number | `2000` | Works | The time between two exchanges. |
| `peers[].idleMs` | number |  | Works | The longest time between two exchanges while nothing changes. The time doubles from `intervalMs` up to this. By default a Worker has 60000, or `intervalMs` if that is more, and a native server always waits for `intervalMs`. |
| `peers[].allowInsecureHttp` | `true` or `false` | `false` | Works | Permit an `http://` address outside this computer. Everybody on the network can read the documents and the tokens of this connection. |

<!-- /settings -->
