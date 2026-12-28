// This function is also passed directly to Playwright. Keep its dependencies
// inside the function. Each host uses its own store, signer and clock.
export async function examine(input) {
  const { read, write } = input ?? globalThis.client;
  const out = {};
  const kind = "lab/sprint";
  const current = await read.getCreateProtocolVersions({ documentType: kind });
  out.defaults = {
    policy: await read.getCreateSignaturePolicy(),
    versions: current,
  };
  const m = globalThis.Sprint ?? (await read.getDocumentModelModule(kind));
  const empty = await read.newDocument(kind, {
    name: "Week",
    preferredEditor: "lab/editor",
  });
  const a = empty.header.id;
  const names = new Map([[a, "week"]]);
  const id = (k) => names.get(k) ?? "unknown";
  function snapshot(doc) {
    const h = doc.header;
    return {
      id: id(h.id),
      slug: h.slug === h.id ? "self" : h.slug,
      kind: h.documentType,
      branch: h.branch,
      name: h.name,
      editor: h.meta?.preferredEditor ?? null,
      revisions: h.revision,
      protocols: h.protocolVersions,
      version: doc.state.document?.version,
      scopes: Object.keys(doc.state).sort(),
      initialMatches:
        JSON.stringify(doc.initialState?.global) ===
        JSON.stringify(doc.state.global),
      operations: Object.fromEntries(
        Object.entries(doc.operations).map(([k, v]) => [k, v.length]),
      ),
      state: doc.state.global,
    };
  }
  const refs = (receipt) =>
    receipt.token.coordinates
      .map((c) => [id(c.documentId), c.branch, c.scope, c.operationIndex])
      .sort((x, y) => JSON.stringify(x).localeCompare(JSON.stringify(y)));
  const outcome = (job) => ({
    status: job.status,
    deleted: !!job.deletedDocument,
    applied: job.result?.allApplied,
    actions: job.result?.actions.map((x) => [
      x.kind,
      x.scope,
      x.index,
      x.errorCode ?? null,
    ]),
  });
  async function observe(handle) {
    const written = await handle.written;
    const r = await handle.readable;
    const status = handle.jobId ? await read.getJobStatus(handle.jobId) : r.job;
    const waited = handle.jobId ? await read.waitForJob(handle.jobId) : r.job;
    if (
      status.id !== r.job.id ||
      r.job.id !== handle.jobId ||
      written.job.id !== status.id ||
      waited.id !== status.id
    )
      throw Error("Write receipt named a different job");
    return {
      target: id(handle.documentId),
      branch: handle.branch,
      canonical: handle.documentId === r.job.documentId,
      hasJob: !!handle.jobId,
      ref: refs(r),
      ...outcome(r.job),
    };
  }
  async function collect(page, project, resume) {
    const pages = [];
    for (;;) {
      pages.push(page.results.map(project));
      if (typeof page.next !== "function" && !(page.nextCursor && resume))
        return pages;
      if (pages.length > 25) throw Error("non-terminating pages");
      page =
        typeof page.next === "function"
          ? await page.next()
          : await resume(page.nextCursor);
    }
  }
  const edge = (e) => ({
    from: id(e.sourceId),
    to: id(e.targetId),
    kind: e.relationshipType,
    metadata: e.metadata ?? null,
  });
  const docId = (doc) => id(doc.header.id);
  out.draft = snapshot(empty);
  out.free = await write.isDocumentIdTaken(a);
  const first = await write.create(empty);
  out.created = await observe(first);
  out.stored = snapshot(await first.document());
  out.used = await write.isDocumentIdTaken(a);
  const member = await write.createEmpty(kind, {
    name: "Review",
    parentIdentifier: a,
  });
  const b = member.documentId;
  names.set(b, "review");
  out.child = await observe(member);
  const extra = await write.createEmpty(kind, { name: "Next" });
  const c = extra.documentId;
  names.set(c, "next");
  await extra.readable;
  out.rename = await observe(await write.rename(a, "Plan"));
  out.editor = await observe(await write.setPreferredEditor(a, "lab/board"));
  out.noUpgrade = await observe(await write.upgradeDocument(a));
  out.link = await observe(
    await write.addRelationship(a, c, "ref", { number: 1 }),
  );
  out.update = await observe(
    await write.updateRelationship(a, c, "ref", { number: 2 }),
  );
  out.children = (await read.getOutgoingRelationships(a, "child")).results.map(
    docId,
  );
  out.parents = (await read.getIncomingRelationships(b, "child")).results.map(
    docId,
  );
  out.before = (await read.getOutgoingRelationshipEdges(a, "ref")).results.map(
    edge,
  );
  const moved = await write.moveRelationship(a, b, c, "ref");
  out.removed = await observe(moved.removed);
  out.added = await observe(moved.added);
  out.after = (await read.getIncomingRelationshipEdges(c, "ref")).results.map(
    edge,
  );
  out.unlinked = await observe(await write.removeRelationship(b, c, "ref"));
  const { actions } = m;
  const edit = await write.execute(a, "main", [
    actions.setGoal({ goal: "Deliver" }),
  ]);
  out.edit = await observe(edit);
  out.deniedByReducer = await observe(
    await write.execute(a, "main", [actions.completeTask({ id: "missing" })]),
  );
  const batch = await write.executeBatch({
    jobs: [
      {
        key: "draft",
        documentId: a,
        scope: "global",
        branch: "main",
        actions: [actions.addTask({ id: "k", title: "Sign off" })],
        dependsOn: [],
      },
      {
        key: "done",
        documentId: a,
        scope: "global",
        branch: "main",
        actions: [actions.completeTask({ id: "k" })],
        dependsOn: ["draft"],
      },
    ],
  });
  await batch.readable;
  out.batch = [
    await observe(batch.handles.draft),
    await observe(batch.handles.done),
  ];
  const targets = await write.undoRedoTargets(a, "global", { branch: "main" });
  out.undoTarget = [!!targets.undoTarget, !!targets.redoTarget];
  out.undo = await observe(await write.undo(a));
  out.undone = (await read.get(a)).state.global.tasks;
  out.available = await write.undoRedoAvailability(a);
  out.redo = await observe(await write.redo(a));
  // Three edits of one group, as an editor marks them. The client takes back
  // one of them.
  const group = "~ug:" + crypto.randomUUID();
  const grouped = ["x", "y", "z"].map((id) => {
    const action = actions.addTask({ id, title: id });
    return { ...action, id: action.id + group };
  });
  await (
    await write.execute(c, "main", grouped)
  ).readable;
  const tasks = async () =>
    (await read.get(c)).state.global.tasks.map((task) => task.id);
  await (
    await write.undo(c)
  ).readable;
  out.groupUndone = await tasks();
  await (
    await write.redo(c)
  ).readable;
  out.groupRedone = await tasks();
  out.current = snapshot(await read.get(a));
  out.projected = snapshot(await read.get(a, { scopes: ["global"] }));
  out.repeated = (await read.getMany([a, b, a])).map(docId);
  out.resolve = id(await read.resolveIdOrSlug(a));
  out.served = [await read.isServed(a), await read.isServed("missing")];
  const description = await write.describe(a);
  out.describe = {
    ...description,
    documentId: id(description.documentId),
    slug: description.slug === a ? "self" : description.slug,
  };
  out.evaluate = await write.evaluateActions(a, "main", [
    { scope: "global", type: "SET_GOAL", input: { goal: "Read" } },
  ]);
  out.members = await collect(await read.find({ parentId: a }), docId);
  out.page = await collect(
    await read.find({ type: kind }, undefined, { cursor: "0", limit: 2 }),
    docId,
  );
  const row = (op) => [
    op.action.type,
    op.action.scope,
    op.index,
    op.skip,
    !!op.error,
    !!op.action.context?.signer,
  ];
  async function operations(view, limit) {
    const request = (cursor) =>
      read.getOperations(a, view, undefined, { cursor, limit });
    return collect(await request("0"), row, request);
  }
  out.ops = await operations({ scopes: ["global"] }, 2);
  out.all = await operations(undefined, 4);
  out.deleted = await observe(await write.deleteDocument(b));
  out.multiple = [];
  for (const h of await write.deleteDocuments([c, a]))
    out.multiple.push(await observe(h));
  out.retained = await write.isDocumentIdTaken(a);
  out.hidden = await collect(await read.find({ type: kind }), docId);
  // Moves of a relationship that is not there, and to the same parent.
  const [from, to, item] = await Promise.all(
    ["From", "To", "Item"].map(async (name) => {
      const handle = await write.createEmpty(kind, { name });
      await handle.readable;
      names.set(handle.documentId, name);
      return handle.documentId;
    }),
  );
  const parents = async () =>
    (await read.getIncomingRelationshipEdges(item, "ref")).results.map(edge);
  const absent = await write.moveRelationship(from, to, item, "ref");
  out.absent = [await observe(absent.removed), await observe(absent.added)];
  out.placed = await parents();
  await write.updateRelationship(to, item, "ref", { number: 3 });
  const again = await write.moveRelationship(from, to, item, "ref");
  out.again = [await observe(again.removed), await observe(again.added)];
  const same = await write.moveRelationship(to, to, item, "ref");
  out.same = [
    (await same.removed.readable).job.status,
    (await same.added.readable).job.status,
  ];
  out.settled = await parents();
  out.unknown = await write
    .updateRelationship(from, item, "ref", { number: 4 })
    .then(() => "accepted")
    .catch((error) => error.name);
  return out;
}

export const ClientContract = () => ({
  name: "client-contract",
  sdl: "type Query { version: Int! } type Mutation { observe: String! }",
  resolvers: {
    Query: { version: () => 1 },
    Mutation: {
      observe: async (_, args, { clients }) =>
        JSON.stringify(await examine(clients)),
    },
  },
});
