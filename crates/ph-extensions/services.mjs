// Optional services. The operator chooses connections, never the package.
let database, embeddedDb;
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
        max: 4,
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
    database = createRelationalDb(new Kysely({ dialect }));
  }
}
function packageServices() {
  return {
    relationalDb: database,
    analyticsStore,
    attachments: { forSubject: () => attachments },
    http: httpScope,
  };
}
async function closeServices() {
  await database?.destroy();
  if (embeddedDb && !embeddedDb.closed) await embeddedDb.close();
}
function resource(name, method, input) {
  return call("resource", { name, method, input });
}

const analyticsStore = analyticsAdapter(resource);

async function createAttachments() {
  const { createAttachmentClient, AttachmentAlreadyExists } =
    await import("@powerhousedao/reactor-attachments/client");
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
