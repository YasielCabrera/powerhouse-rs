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
    if (!scopes.has(row.scope)) scopes.set(row.scope, []);
    scopes.get(row.scope).push(row);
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

const below = (nodes, id) => {
  const found = new Set(nodes.has(id) ? [id] : []);
  for (const above of found)
    for (const node of nodes.values())
      if (node.parentFolder === above) found.add(node.id);
  return found;
};
// A Reactor Drive also takes the actions of a Document Drive. Whether this was
// one of them.
function nodeAction(nodes, type, input) {
  const node = nodes.get(input.id ?? input.srcFolder ?? input.srcId);
  if (type === "ADD_FILE" || (type === "ADD_FOLDER" && !input.folderId)) {
    const { id, name, parentFolder } = input;
    const kind = type === "ADD_FILE" ? "file" : "folder";
    if (id) nodes.set(id, { id, name, kind, parentFolder });
  } else if (type === "UPDATE_FILE" || type === "UPDATE_NODE") {
    if (!node) return true;
    node.name = input.name ?? node.name;
    if (type === "UPDATE_NODE" && input.parentFolder === null)
      node.parentFolder = null;
  } else if (type === "MOVE_NODE") {
    const parent = input.targetParentFolder || null;
    if (node && !below(nodes, node.id).has(parent)) node.parentFolder = parent;
  } else if (type === "COPY_NODE") {
    const { targetId: id, targetName, targetParentFolder } = input;
    if (node && id)
      nodes.set(id, {
        ...{ ...node, id, name: targetName || node.name },
        parentFolder: targetParentFolder || null,
      });
  } else if (type === "DELETE_NODE")
    for (const id of below(nodes, input.id)) nodes.delete(id);
  else return false;
  return true;
}

// The nodes of a Reactor Drive, oldest first. Its state does not have them: a
// folder is an operation of the document scope, and a file is a relationship.
function treeOf(rows) {
  const nodes = new Map();
  for (const { action, error, deniedReason } of rows) {
    if (error || deniedReason) continue;
    const { type, input } = action;
    if (nodeAction(nodes, type, input ?? {})) continue;
    const id = input?.folderId || input?.targetId;
    const file = input?.relationshipType === "drive/child";
    if (type === "ADD_FOLDER" && input.folderId)
      nodes.set(id, {
        ...{ id, name: input.name, kind: "folder" },
        parentFolder: input.parentFolderId,
      });
    else if (type === "ADD_RELATIONSHIP" && file)
      nodes.set(id, {
        ...{ id, kind: "file" },
        parentFolder: input.metadata?.parentFolderId,
      });
    else if (type === "UPDATE_FOLDER" && nodes.has(id)) {
      const { name, parentFolderId: parentFolder } = input;
      const node = nodes.get(id);
      if (name !== undefined) node.name = name;
      if (parentFolder !== undefined) node.parentFolder = parentFolder;
    } else if (
      type === "REMOVE_FOLDER" ||
      (type === "REMOVE_RELATIONSHIP" && file)
    )
      nodes.delete(id);
  }
  return nodes;
}

async function earlierDrive(store, drive, branches, views) {
  const { slug, global, header } = views.get(drive.id) ?? {};
  const children = (
    await store.query(
      "DocumentRelationship",
      `SELECT "targetId" AS id FROM reactor."DocumentRelationship"
       WHERE "sourceId"=$1 AND "relationshipType" IN ('child','drive/child')
       ORDER BY "createdAt"`,
      [drive.id],
    )
  ).filter(({ id }) => !views.get(id)?.deleted);
  let nodes = global?.nodes;
  if (!nodes) {
    const scopes = branches.get("main");
    // TypeScript applies each row when it arrives, also one with an earlier time
    // and one that a later row replaces. The ID of a row has this order.
    const rows = ["document", "global"].flatMap(
      (scope) => scopes?.get(scope) ?? [],
    );
    const tree = treeOf(rows.sort((a, b) => Number(a.id) - Number(b.id)));
    // A document that was created in the drive has only this relationship.
    for (const { id } of children)
      if (!tree.has(id)) tree.set(id, { id, kind: "file" });
    nodes = [...tree.values()];
  }
  return {
    ...drive,
    slug,
    icon: global?.icon,
    preferredEditor: header?.meta?.preferredEditor,
    children: children.length,
    nodes: nodes.map(({ id, name, kind, parentFolder }) => ({
      ...{ id, kind, parentFolder },
      name: name ?? (views.get(id)?.name || id),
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
        drive = await earlierDrive(store, { id, type, name }, branches, views);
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
  // A new drive is of no use when all its documents stay behind, or when nobody
  // knows where they were.
  const copied = new Set(result.filter((d) => !d.reason).map((d) => d.id));
  for (const [document, reason] of rebuilt) {
    const { nodes, children } = document.drive;
    const files = nodes.filter(({ kind }) => kind === "file");
    const lost = !nodes.length && children > 0;
    if (!lost && (!files.length || files.some(({ id }) => copied.has(id))))
      continue;
    document.reason = lost
      ? `${reason} The drive has no files or folders, but the store has relationships from it to other documents (${children}). These are copied without a drive.`
      : reason;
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
