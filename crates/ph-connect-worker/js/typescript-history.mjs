// Reads documents from the tables of the TypeScript Reactor and turns them into
// jobs for `loadBatch`. The browser copy and the imports of the CLI share it.

// `query` returns no rows for a table that an older release did not have.
export function tables(db, schema = "reactor") {
  const query = async (table, sql, params) => {
    const [{ found }] = (
      await db.query("SELECT to_regclass($1) IS NOT NULL AS found", [
        `${schema}."${table}"`,
      ])
    ).rows;
    return found ? (await db.query(sql, params)).rows : [];
  };
  return { query, close: () => db.close() };
}

// The rows that count. A row with a skip replaces the rows before it.
export function effective(rows) {
  const result = [];
  let next = Infinity;
  for (const row of rows.toReversed())
    if (row.index < next) {
      result.push(row);
      next = row.index - row.skip;
    }
  return result.reverse();
}

const scopeOrder = ["document", "auth", "global", "local"];
const rank = (scope) => {
  const index = scopeOrder.indexOf(scope);
  return index < 0 ? scopeOrder.length : index;
};

export async function branchesOf(store, id) {
  const rows = await store.query(
    "Operation",
    `SELECT * FROM reactor."Operation" WHERE "documentId"=$1 ORDER BY branch,scope,index`,
    [id],
  );
  const branches = new Map();
  for (const row of rows) {
    const scopes = branches.get(row.branch) ?? new Map();
    branches.set(row.branch, scopes);
    scopes.set(row.scope, [...(scopes.get(row.scope) ?? []), row]);
  }
  return branches;
}

// The one protocol that Rust supports. TypeScript reads a document without
// versions as the first one.
const supported = { "base-reducer": 3, signature: 2 };
const isSupported = (versions) =>
  Object.entries(supported).every(([name, n]) => versions[name] === n);
const protocolText = (versions) =>
  `base-reducer ${versions["base-reducer"] ?? 1} and ` +
  (versions.signature === undefined
    ? "legacy signatures"
    : `signature ${versions.signature}`);
const oldFormat = (versions) =>
  `It has an earlier document format: ${protocolText(versions)}. This version supports ${protocolText(supported)}. Copy the document in TypeScript first, see "Copy documents of an earlier protocol" in docs/operations.md.`;
const versionsOf = (branches) =>
  branches.get("main")?.get("document")?.[0]?.action.input.protocolVersions ??
  {};
const driveTypes = ["powerhouse/document-drive", "powerhouse/reactor-drive"];

// Why Rust cannot hold this document, or undefined.
function refusal(type, branches, models, place) {
  const known = models.filter((model) => model.id === type);
  if (!known.length && type === "powerhouse/document-model")
    return "It is the design of a document model. Only the TypeScript version can open it.";
  if (!known.length) return `${place} has no document model for this type.`;
  for (const scopes of branches.values()) {
    const created = scopes.get("document")?.[0];
    if (created?.action.type !== "CREATE_DOCUMENT")
      return "Its history has no beginning.";
    const versions = created.action.input.protocolVersions ?? {};
    if (!isSupported(versions)) return oldFormat(versions);
    for (const rows of scopes.values()) {
      if (rows.some((row, i) => row.index !== i))
        return "Its history is not complete.";
      const kept = new Set(effective(rows).map((row) => row.opId));
      for (const { action, opId } of rows) {
        if (!action.context?.signer?.signatures?.length)
          return "It has changes without a signature.";
        if (["UNDO", "REDO"].includes(action.type) || !kept.has(opId))
          return "It uses an earlier format of undo.";
        const version =
          action.type === "UPGRADE_DOCUMENT" && action.input.toVersion;
        if (version && !known.some((model) => model.version === version))
          return `${place} has no version ${version} of its document model.`;
      }
    }
  }
}

async function earlierDrive(store, drive, { slug, global, header }) {
  // A Reactor Drive keeps its files as relationships.
  const children = async () =>
    (
      await store.query(
        "DocumentRelationship",
        `SELECT "targetId" AS id FROM reactor."DocumentRelationship"
         WHERE "sourceId"=$1 AND "relationshipType"='child' ORDER BY "createdAt"`,
        [drive.id],
      )
    ).map(({ id }) => ({ id, name: id, kind: "file" }));
  const nodes = global?.nodes ?? (await children());
  return {
    ...drive,
    slug,
    icon: global?.icon,
    preferredEditor: header?.meta?.preferredEditor,
    nodes: nodes.map(({ id, name, kind, parentFolder }) => ({
      id,
      name,
      kind,
      parentFolder,
    })),
  };
}

// `place` names the program that asks, for the reasons.
export async function documentsOf(store, models, place = "This site") {
  // An erased document has only the row that says so.
  const rows = await store.query(
    "Operation",
    `SELECT "documentId" AS id, "documentType" AS type FROM reactor."Operation"
     WHERE action->>'type'<>'PURGE_DOCUMENT' GROUP BY 1,2 ORDER BY min("Operation".id)`,
  );
  const views = new Map(
    (
      await store.query(
        "DocumentSnapshot",
        `SELECT "documentId" AS id, bool_or("isDeleted") AS deleted,
           coalesce(nullif(max(name) FILTER (WHERE scope='header'),''),
             max(content->>'name') FILTER (WHERE scope='global')) AS name,
           max(slug) FILTER (WHERE scope='header') AS slug,
           (array_agg(content) FILTER (WHERE scope='global'))[1] AS global,
           (array_agg(content) FILTER (WHERE scope='header'))[1] AS header
         FROM reactor."DocumentSnapshot" WHERE branch='main' GROUP BY 1`,
      )
    ).map((row) => [row.id, row]),
  );
  const connected = new Set(
    (
      await store.query(
        "sync_remotes",
        "SELECT collection_id AS id FROM reactor.sync_remotes WHERE channel_type='gql'",
      )
    ).map((row) => row.id),
  );
  const result = [];
  const rebuilt = new Map();
  for (const { id, type } of rows) {
    const branches = await branchesOf(store, id);
    const view = views.get(id) ?? {};
    const name = view.name || id;
    let reason = refusal(type, branches, models, place);
    let drive;
    // TypeScript gives this format to each drive with a chosen id, but its
    // documents can have the current one. They need a drive that lists them.
    const earlier = reason === oldFormat(versionsOf(branches));
    if (earlier && driveTypes.includes(type) && !view.deleted) {
      if (connected.has("drive.main." + id))
        reason +=
          " Its documents are copied, and they appear when the Switchboard has a new drive with them.";
      else {
        reason = undefined;
        drive = await earlierDrive(store, { id, type, name }, view);
      }
    }
    const document = {
      id,
      type,
      name,
      deleted: Boolean(view.deleted),
      reason,
      drive,
      files: [...branches.values()].some((scopes) =>
        [...scopes.values()].some((stream) =>
          stream.some(({ action }) =>
            JSON.stringify(action.input ?? null).includes("attachment://"),
          ),
        ),
      ),
    };
    result.push(document);
    if (drive) rebuilt.set(document, oldFormat(versionsOf(branches)));
  }
  // A new drive is of no use when all its documents stay behind.
  const copied = new Set(result.filter((d) => !d.reason).map((d) => d.id));
  for (const [document, reason] of rebuilt) {
    const files = document.drive.nodes.filter(({ kind }) => kind === "file");
    if (!files.length || files.some(({ id }) => copied.has(id))) continue;
    document.reason = reason;
    document.drive = undefined;
  }
  return result;
}

const iso = (value) => (value instanceof Date ? value.toISOString() : value);
export const operation = (row) => ({
  id: row.opId,
  index: row.index,
  skip: row.skip,
  hash: row.hash,
  timestampUtcMs: iso(row.timestampUtcMs),
  action: row.action,
});

const pageSize = 500;
const pageBytes = 8 * 1024 * 1024;
function* pages(rows) {
  let [page, bytes] = [[], 0];
  for (const row of rows.map(operation)) {
    const size = JSON.stringify(row).length;
    if (page.length === pageSize || (page.length && bytes + size > pageBytes)) {
      yield page;
      [page, bytes] = [[], 0];
    }
    page.push(row);
    bytes += size;
  }
  if (page.length) yield page;
}

// The jobs that add what the new store does not know yet.
export function plan({ id, type }, branch, scopes, known) {
  const jobs = [];
  for (const [scope, rows] of [...scopes].sort(
    ([a], [b]) => rank(a) - rank(b),
  )) {
    const missing = effective(rows).filter((row) => !known.has(row.opId));
    for (const operations of pages(missing))
      jobs.push({
        key: "copy-" + jobs.length,
        documentId: id,
        documentType: type,
        branch,
        scope,
        operations,
        dependsOn: jobs.length ? ["copy-" + (jobs.length - 1)] : [],
        externalDeps: [],
      });
  }
  return jobs;
}

// A policy can name a group, so the groups come first.
export const groupsFirst = (documents) =>
  documents.toSorted(
    (a, b) =>
      Number(b.type === "powerhouse/reactor-group") -
      Number(a.type === "powerhouse/reactor-group"),
  );
