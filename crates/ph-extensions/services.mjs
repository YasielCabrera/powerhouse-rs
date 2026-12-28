// A package can use every member that docs/packages.md lists. Reading another
// member of the TypeScript host gives an error with its name.
const refusal = (name, hint) =>
  new Error(
    name +
      " is not supported by this host." +
      (hint ? " " + hint : "") +
      " See the package contract in docs/packages.md",
  );
// JavaScript itself reads these names of an object.
const probed = (key) =>
  typeof key === "symbol" || key === "then" || key === "toJSON";
/** Throw for a member that `members` does not have. */
function supported(name, members) {
  return new Proxy(members, {
    get(target, key) {
      if (key in target || probed(key)) return Reflect.get(target, key);
      throw refusal(name + "." + key);
    },
  });
}
/** A base class copies its services, so only the use of one can fail. */
function missing(name, hint) {
  const refuse = () => {
    throw refusal(name, hint);
  };
  return new Proxy(Object.freeze({}), {
    get: (_, key) => (probed(key) ? undefined : refuse()),
    set: refuse,
  });
}
/** Fail as soon as one of these members is read. The host may still set it. */
function refuseMembers(target, owner, names) {
  for (const name of names)
    Object.defineProperty(target, name, {
      configurable: true,
      get() {
        throw refusal(owner + "." + name);
      },
      set(value) {
        Object.defineProperty(target, name, {
          value,
          configurable: true,
          enumerable: true,
          writable: true,
        });
      },
    });
  return target;
}

// Optional services. The operator chooses connections, never the package.
let database, embeddedDb, databaseProblem;
async function openServices(req) {
  if (!["processor", "subgraph", "job", "plugin"].includes(req.kind)) return;
  const uri = process.env.PH_EXTENSION_DATABASE_URL;
  if (uri || config.database === "memory") {
    const [
      { Kysely, PostgresDialect },
      { createRelationalDb, HardenedPGliteDialect },
    ] = await Promise.all([import("kysely"), import("@powerhousedao/reactor")]);
    let dialect;
    if (uri) {
      const { default: pg } = await import("pg");
      const pool = new pg.Pool({
        connectionString: uri,
        max: 8,
        connectionTimeoutMillis: 5000,
        application_name: "powerhouse-package/" + (req.package ?? req.export),
      });
      dialect = new PostgresDialect({ pool });
    } else {
      const { PGlite } = await import("@electric-sql/pglite");
      embeddedDb = new PGlite();
      await embeddedDb.waitReady;
      dialect = new HardenedPGliteDialect(embeddedDb);
    }
    database = createRelationalDb(new Kysely({ dialect: withAccess(dialect) }));
  } else if (req.database?.missing) {
    databaseProblem = req.database.missing;
  } else if (req.database) {
    try {
      database = await openDefaultDatabase(req.database);
    } catch (error) {
      // Many packages never use it, so only the use of it fails.
      databaseProblem = `Install kysely and @powerhousedao/shared for the package (${error.message}).`;
    }
  }
}
function packageServices() {
  return {
    relationalDb:
      database ??
      missing(
        "relationalDb",
        databaseProblem ??
          'Give the package a database with extensionDatabases, or a temporary one with the package option database: "memory".',
      ),
    analyticsStore,
    attachments: { forSubject: () => attachments },
    http: httpScope,
  };
}
function subgraphServices() {
  const policy = local.getStore()?.access?.settings?.policy;
  return {
    readClient: read,
    reactorClient: fullClient(),
    ...packageServices(),
    authorizationService,
    readableDocuments,
    // As in TypeScript, only this policy has permissions per document.
    documentPermissionService:
      policy === "DOCUMENT_PERMISSIONS" ? documentPermissionService : undefined,
    graphqlManager: missing("graphqlManager"),
    syncManager: missing("syncManager"),
    syncServingGate: missing("syncServingGate"),
    inspection: missing("inspection"),
    credentials: missing("credentials"),
  };
}
async function closeServices() {
  await database?.destroy();
  if (embeddedDb && !embeddedDb.closed) await embeddedDb.close();
}
function resource(name, method, input) {
  return call("resource", { name, method, input });
}

// A platform can refuse a random value while it loads the module.
let origin;
const analyticsOrigin = () => (origin ??= crypto.randomUUID());
const listenerFailed = (error) =>
  console.error("A listener of analytics failed:", error);
const analyticsListeners = new AnalyticsListeners({
  watch: (path, on) =>
    send({
      id: 0,
      part: background.part,
      method: "watch",
      path,
      on,
      origin: analyticsOrigin(),
    }),
  // Nobody waits for a listener, and it can work for longer than any request.
  run(work) {
    const scope = background.access ? background : local.getStore();
    const result = local.run(scope, work);
    if (typeof result?.then === "function")
      track(result.then(null, listenerFailed));
  },
});
const analyticsStore = analyticsAdapter(
  resource,
  analyticsListeners,
  analyticsOrigin,
);
/** Another process changed these sources. */
async function analyticsChanged(sources) {
  const { AnalyticsPath } = await library(
    "@powerhousedao/analytics-engine-core",
  );
  const changed = sources.map((source) => AnalyticsPath.fromString(source));
  analyticsListeners.notify(changed).forEach(listenerFailed);
}

async function createAttachments() {
  const { createAttachmentClient, AttachmentAlreadyExists } = await library(
    "@powerhousedao/reactor-attachments/client",
  );
  const request = (method, input) => resource("attachments", method, input);
  return createAttachmentClient(
    streamAttachments(request, AttachmentAlreadyExists, {
      encode: (bytes) => Buffer.from(bytes).toString("base64"),
      decode: (text) => Buffer.from(text, "base64"),
    }),
  );
}
let attachmentClient;
const attachments = new Proxy(Object.create(null), {
  get: (_, method) =>
    method === "then"
      ? undefined
      : async (...args) => {
          const client = await (attachmentClient ??= createAttachments());
          return client[method](...args);
        },
});
