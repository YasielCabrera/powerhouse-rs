// Reads the stopped store of a TypeScript Reactor for `ph-rs import-desktop`
// and `ph-rs import-server`. A PGlite database runs on a copy of its folder,
// and a PostgreSQL database answers in a read-only transaction, so the original
// never changes. The first argument is a file with the request. Each line of the
// output file is one record. The Rust side reads it after this program has ended.
import {
  appendFileSync,
  constants,
  cpSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  branchesOf,
  documentsOf,
  effective,
  groupsFirst,
  operation,
  plan,
  tables,
} from "../../ph-connect-worker/js/typescript-history.mjs";

const request = JSON.parse(readFileSync(process.argv[2], "utf8"));
const temp = mkdtempSync(join(tmpdir(), "ph-typescript-store-"));
const open = [];

// The TypeScript program writes this file next to its open store.
function owner(folder) {
  try {
    const { pid } = JSON.parse(readFileSync(folder + ".lock", "utf8"));
    process.kill(pid, 0);
    return pid;
  } catch (error) {
    // The process exists, but it belongs to another user.
    return error.code === "EPERM" ? "of another user" : undefined;
  }
}

const versions = { 16: "pglite-legacy-02", 17: "@electric-sql/pglite" };
async function pglite(folder, utc) {
  const running = owner(folder);
  if (running)
    throw Error(
      `The ${request.program} still runs (process ${running}). Stop it first.`,
    );
  const version = readFileSync(join(folder, "PG_VERSION"), "utf8").trim();
  if (!Object.hasOwn(versions, version))
    throw Error(
      `The store uses PostgreSQL ${version}, which this tool cannot read`,
    );
  const { PGlite } = await import(versions[version]);
  const directory = join(temp, "store-" + open.length);
  cpSync(folder, directory, {
    recursive: true,
    mode: constants.COPYFILE_FICLONE,
  });
  // The read models keep times in UTC without a zone.
  const parsers = { 1114: (value) => new Date(value.replace(" ", "T") + "Z") };
  const db = new PGlite(directory, utc ? { parsers } : {});
  open.push(() => db.close());
  await db.waitReady;
  return db;
}

const own = [];
async function postgres(name) {
  const { default: pg } = await import("pg");
  const url = process.env[name];
  if (!url) throw Error(`The variable ${name} is empty`);
  const db = new pg.Client({
    connectionString: url,
    application_name: "ph-rs import-server",
  });
  await db.connect();
  open.push(() => db.end());
  // Rows that a running server adds would be missing in the result.
  const { rows: self } = await db.query("SELECT pg_backend_pid() AS pid");
  if (request.requireStopped) {
    const { rows } = await db.query(
      `SELECT DISTINCT coalesce(nullif(application_name,''),'without a name') AS name,
         coalesce(host(client_addr),'local') AS address
       FROM pg_stat_activity WHERE datname=current_database()
         AND pid<>pg_backend_pid() AND pid<>ALL($1::int[])
         AND coalesce(backend_type,'client backend')='client backend'`,
      [own],
    );
    if (rows.length)
      throw Error(
        `Other programs use the database in ${name}: ${rows
          .map((row) => `${row.name} (${row.address})`)
          .join(
            ", ",
          )}. Stop the TypeScript server first. If none of these programs is a TypeScript server, use --ignore-connections`,
      );
  }
  own.push(self[0].pid);
  await db.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  return db;
}

const connect = ({ folder, variable }, utc) =>
  folder ? pglite(folder, utc) : postgres(variable);
const write = (kind, value) =>
  appendFileSync(request.output, JSON.stringify({ [kind]: value }) + "\n");

const text = (value) =>
  value instanceof Date ? value.toISOString() : String(value);

async function documents(store) {
  const all = await documentsOf(store, request.models, request.place);
  for (const document of groupsFirst(all)) {
    const branches = [];
    const attachments = new Set();
    if (!document.reason && !document.drive)
      for (const [branch, scopes] of await branchesOf(store, document.id)) {
        const rows = [...scopes.values()].flatMap(effective);
        for (const { action } of rows)
          for (const [, hash] of JSON.stringify(action.input ?? null).matchAll(
            /attachment:\/\/v1:([0-9a-f]{64})/g,
          ))
            attachments.add(hash);
        branches.push({
          branch,
          jobs: plan(document, branch, scopes, new Set()),
          hashes: Object.fromEntries(rows.map((row) => [row.opId, row.hash])),
        });
      }
    write("document", {
      ...document,
      branches,
      attachments: [...attachments],
    });
  }
}

async function markers(store) {
  const rows = await store.query(
    "document_collections",
    `SELECT o.*, ARRAY(SELECT "collectionId" FROM reactor.document_collections c
       WHERE c."documentId"=o."documentId") AS collections
     FROM reactor."Operation" o WHERE action->>'type'='PURGE_DOCUMENT' ORDER BY o.id`,
  );
  const prefix = "drive.main.";
  for (const row of rows)
    write("marker", {
      id: row.documentId,
      operation: operation(row),
      drives: row.collections
        .filter((id) => id.startsWith(prefix))
        .map((id) => id.slice(prefix.length)),
    });
}

// An earlier release has these tables in the store of its read models. The
// server copies them only while the new ones are empty, and then it reads only
// the new ones. The earlier rows can hold grants that were revoked since.
async function permissions(stores) {
  const found = new Map();
  const row = (id) => {
    if (!found.has(id))
      found.set(id, { id, users: new Map(), operations: new Map() });
    return found.get(id);
  };
  for (const [store, schema] of stores) {
    const all = (table) =>
      store.query(table, `SELECT * FROM ${schema}."${table}"`);
    for (const item of await all("DocumentProtection"))
      Object.assign(row(item.documentId), {
        protected: item.protected,
        owner: item.ownerAddress ?? undefined,
      });
    const grant = (item) => ({
      user: item.userAddress,
      by: item.grantedBy,
      createdAt: text(item.createdAt),
      updatedAt: text(item.updatedAt ?? item.createdAt),
    });
    for (const item of await all("DocumentPermission"))
      row(item.documentId).users.set(item.userAddress, {
        ...grant(item),
        level: item.permission,
      });
    for (const item of await all("OperationUserPermission"))
      row(item.documentId).operations.set(
        item.operationType + " " + item.userAddress,
        { ...grant(item), operation: item.operationType },
      );
    if (found.size) break;
  }
  for (const { users, operations, ...item } of found.values())
    write("permissions", {
      ...item,
      users: [...users.values()],
      operations: [...operations.values()],
    });
}

async function attachments(store) {
  const rows = await store.query(
    "attachment",
    "SELECT * FROM attachments.attachment WHERE status='available'",
  );
  for (const row of rows)
    write("attachment", {
      hash: row.hash,
      fileName: row.file_name,
      mimeType: row.mime_type,
      extension: row.extension,
      sizeBytes: Number(row.size_bytes),
      source: row.source,
      status: row.status,
      createdAtUtc: row.created_at_utc,
      lastAccessedAtUtc: row.last_accessed_at_utc,
      expiresAtUtc: null,
    });
}

// A connection to another server. A value that does not move can be a token, so
// only its name leaves this program.
function remote(row) {
  const lost = [];
  const { url, pollIntervalMs, ...others } = row.channel_parameters ?? {};
  // "drive.<branch>.<drive>", and only the branch can contain a dot.
  const [, branch, drive] =
    /^drive\.(.+)\.([^.]+)$/s.exec(row.collection_id) ?? [];
  if (!drive) lost.push("collection_id");
  else if (branch !== row.filter_branch) lost.push("filter_branch");
  let address;
  if (typeof url === "string" && URL.canParse(url)) {
    const { protocol, host, pathname, username, password, search, hash } =
      new URL(url);
    address = `${protocol}//${host}${pathname}`;
    if (username || password) lost.push("user and password of url");
    if (search) lost.push("query of url");
    if (hash) lost.push("fragment of url");
  } else lost.push("url");
  const valid =
    Number.isInteger(pollIntervalMs) &&
    pollIntervalMs >= 50 &&
    pollIntervalMs <= 86_400_000;
  if (pollIntervalMs !== undefined && !valid) lost.push("pollIntervalMs");
  lost.push(...Object.keys(others).sort());
  // The store of an earlier release does not have these two columns.
  if (row.bound_address) lost.push("bound_address");
  if (row.persistence && row.persistence !== "durable")
    lost.push("persistence");
  return {
    name: row.name,
    id: row.channel_id || row.name,
    ...{ drive, branch, url: address },
    documents: row.filter_document_ids ?? [],
    scopes: row.filter_scopes ?? [],
    intervalMs: valid ? pollIntervalMs : undefined,
    lost,
  };
}

// What the formats do not allow to move. It stays work for the operator.
async function remainder(store, reads) {
  const processors = await store.query(
    "ProcessorCursor",
    `SELECT DISTINCT "factoryId" AS name FROM reactor."ProcessorCursor" ORDER BY 1`,
  );
  if (processors.length)
    write(
      "manual",
      `Positions of processors are not copied. A processor that you install here starts from the first operation: ${processors.map((row) => row.name).join(", ")}`,
    );
  const remotes = await store.query(
    "sync_remotes",
    `SELECT * FROM reactor.sync_remotes WHERE channel_type='gql' ORDER BY name`,
  );
  for (const row of remotes) write("remote", remote(row));
  if (remotes.length)
    write(
      "manual",
      `Connections to other servers are not copied: ${remotes.length}. "remotes" has each one. Add its "peer" to "peers" in the settings of this server, with "authenticated" if the other server needs a token`,
    );
  const { rows } = await reads.query(
    `SELECT DISTINCT table_schema AS name FROM information_schema.tables
     WHERE table_type='BASE TABLE' AND table_schema NOT LIKE 'pg\\_%'
       AND table_schema NOT IN ('information_schema','public','reactor','attachments')
     ORDER BY 1`,
  );
  if (rows.length)
    write(
      "manual",
      `The tables of packages and read models are not copied. They are in the schemas ${rows.map((row) => row.name).join(", ")}`,
    );
}

let failure;
try {
  const db = await connect(request.store);
  const store = tables(db);
  if (
    !(await db.query(`SELECT to_regclass('reactor."Operation"') AS name`))
      .rows[0].name
  )
    throw Error("It has no documents of a TypeScript Reactor");
  await documents(store);
  if (request.server) {
    const { reads: other } = request;
    const reads =
      !other || (other.folder && !existsSync(join(other.folder, "PG_VERSION")))
        ? db
        : await connect(other, true);
    await markers(store);
    await permissions([
      [store, "reactor"],
      [tables(reads, "public"), "public"],
    ]);
    await attachments(tables(reads, "attachments"));
    await remainder(store, reads);
  }
} catch (error) {
  // Only the message, because the other fields can contain the URL.
  failure = error.message;
} finally {
  for (const close of open.reverse()) await close().catch(() => {});
  rmSync(temp, { recursive: true, force: true, maxRetries: 5 });
}
if (failure) {
  process.stderr.write(failure + "\n");
  process.exitCode = 1;
}
