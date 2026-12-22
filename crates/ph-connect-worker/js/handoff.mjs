// A reversible feature switch for an explicit set of code-first documents.
// Both workers keep their own PGlite store, cursor journal and signing key.
// Every participating tab must use run() for writes and pause peer sync during
// switchTo(). The app owns the list of complete, readable branches.
function stable(value) {
  return JSON.stringify(value, (_, v) =>
    v && typeof v === "object" && !Array.isArray(v)
      ? Object.fromEntries(
          Object.keys(v)
            .sort()
            .map((key) => [key, v[key]]),
        )
      : v,
  );
}
function check(ok, message) {
  if (!ok) throw Error("HandoffError: " + message);
}
function signed(op) {
  const a = op.action;
  const signer = a.context?.signer;
  check(op.id && a.id && signer?.signatures?.length, "unsigned history");
  // prevOpHash, prevOpIndex and nonce in the local context are host-only.
  return stable([
    op.id,
    op.index,
    op.skip,
    op.hash,
    op.error ?? null,
    op.deniedReason ?? null,
    a.id,
    a.type,
    a.scope,
    a.timestampUtcMs,
    a.input,
    signer,
  ]);
}
async function rows(client, id, branch, scope, count, limit) {
  const result = [];
  let cursor = "";
  do {
    const page = await client.read.getOperations(
      id,
      { branch, scopes: [scope] },
      undefined,
      { cursor, limit },
    );
    for (const op of page.results) {
      check(
        op.index === result.length && op.action.scope === scope,
        "gap in " + scope,
      );
      signed(op);
      result.push(op);
    }
    const next = page.nextCursor ?? "";
    check(
      !next ||
        (next !== cursor && page.results.length && result.length < count),
      "invalid operation cursor",
    );
    cursor = next;
  } while (cursor);
  check(result.length === count, "incomplete " + scope + " history");
  return result;
}
async function snapshot(client, { id, branch = "main" }, models, limit) {
  const d = await client.read.get(id, { branch });
  const type = d.header.documentType;
  check(id === d.header.id, "expected an id rather than a slug");
  check(
    Object.hasOwn(models, type) &&
      models[type].includes(d.state.document?.version),
    "unsupported model version",
  );
  for (const scope of ["document", "auth", "global", "local"]) {
    check(Object.hasOwn(d.state, scope), "incomplete administrative view");
  }
  const streams = new Map();
  const counts = d.header.revision;
  check(counts.document > 0, "missing signed genesis");
  for (const scope of ["document", "auth", "global", "local"]) {
    const count = counts[scope] ?? 0;
    if (count)
      streams.set(scope, await rows(client, id, branch, scope, count, limit));
  }
  check(
    Object.keys(counts).every((scope) => !counts[scope] || streams.has(scope)),
    "unsupported scope",
  );
  const { name, slug, meta, protocolVersions } = d.header;
  const view = stable([
    id,
    type,
    name,
    slug ?? "",
    meta ?? {},
    protocolVersions,
    d.state,
  ]);
  return { id, branch, type, streams, view };
}
function missing(source, target) {
  check(!target || target.type === source.type, "document type mismatch");
  const pending = new Map();
  for (const [scope, ops] of target?.streams ?? []) {
    const rows = source.streams.get(scope);
    check(
      rows && rows.length >= ops.length,
      "destination has independent changes",
    );
    check(
      ops.every((op, i) => signed(rows[i]) === signed(op)),
      "histories diverged in " + scope,
    );
  }
  for (const [scope, ops] of source.streams) {
    const count = target?.streams.get(scope)?.length ?? 0;
    if (count < ops.length) pending.set(scope, ops.slice(count));
  }
  return pending;
}
export function workerSwitch({
  name,
  clients,
  initial,
  models,
  documents,
  pageSize = 100,
}) {
  check(
    name && Object.hasOwn(clients, initial) && documents.length,
    "missing worker switch configuration",
  );
  check(
    Number.isInteger(pageSize) && pageSize >= 1 && pageSize <= 1000,
    "bad page size",
  );
  const lock = "ph-rpc4:" + name;
  const active = () => {
    const current = localStorage.getItem(lock) ?? initial;
    check(Object.hasOwn(clients, current), "unknown active worker");
    return current;
  };
  // Writes finish before the exclusive handoff lock is granted. Resolve
  // the active worker inside the lock, even in a tab that missed storage events.
  const run = (fn) =>
    navigator.locks.request(lock, { mode: "shared" }, async () => {
      const owner = active();
      return fn(clients[owner], owner);
    });
  const inspect = (client, key) => snapshot(client, key, models, pageSize);
  const switchTo = (next) =>
    navigator.locks.request(lock, { mode: "exclusive" }, async () => {
      const current = active();
      check(
        Object.hasOwn(clients, next) && clients[current] !== clients[next],
        "invalid destination worker",
      );
      const before = clients[current];
      const after = clients[next];
      const jobs = [];
      const originals = [];
      for (const key of documents) {
        const source = await inspect(before, key);
        const { id, branch, type } = source;
        const target = (await after.read.isServed(id, { branch }))
          ? await inspect(after, key)
          : null;
        const pending = missing(source, target);
        originals.push(source);
        for (const [scope, operations] of pending) {
          for (let i = 0; i < operations.length; i += pageSize) {
            const index = jobs.length;
            jobs.push({
              key: "handoff-" + index,
              branch,
              documentId: id,
              documentType: type,
              scope,
              operations: operations.slice(i, i + pageSize),
              dependsOn: index ? ["handoff-" + (index - 1)] : [],
              externalDeps: [],
            });
          }
        }
      }
      if (jobs.length) {
        const result = await after.write.loadBatch({ jobs });
        for (const { key } of jobs)
          check(
            result.jobs[key] && result.jobs[key].status !== "FAILED",
            "import failed",
          );
      }
      for (const source of originals) {
        for (const peer of [before, after]) {
          const final = await inspect(peer, source);
          check(
            !missing(source, final).size && source.view === final.view,
            "state or history changed during handoff",
          );
        }
      }
      // One small atomic pointer is the only cross-store state. A crash
      // before it leaves the old worker active. A retry resumes at the
      // verified prefix that the destination already durably committed.
      localStorage.setItem(lock, next);
      return {
        from: current,
        to: next,
        documents: originals.length,
        operations: jobs.reduce((n, j) => n + j.operations.length, 0),
      };
    });
  return { active, run, switchTo };
}
