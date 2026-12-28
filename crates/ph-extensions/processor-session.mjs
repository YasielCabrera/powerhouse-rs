/** The part of `IDocumentView` that a processor can use outside TypeScript. */
export function processorReadModel(name, read) {
  if (name !== "document" && name !== "document-view")
    throw new Error(
      name === "document-indexer"
        ? 'Read model "document-indexer" is not available on this host. Read relationships with host.read.getOutgoingRelationshipEdges and host.read.getIncomingRelationshipEdges.'
        : `Read model "${name}" is not available on this host. Use "document-view", or give the package its own table with host.relationalDb.`,
    );
  return Object.freeze({
    ...read,
    name: "document-view",
    getByIdOrSlug: (id, view, token, signal) =>
      read.get(id, view, signal, token),
    findByType: (type, view, paging, token, signal) =>
      read.find({ type }, view, paging, signal, token),
  });
}

/** The states after the last operations as text. Each drive has its own
 * processors, and they all get the same operation, some at the same time. */
export function recentStates({ limit = 8 << 20, time = 5000 } = {}) {
  const states = new Map();
  const loading = new Map();
  let length = 0;
  let timer;
  return async (key, load) => {
    if (states.has(key)) return states.get(key);
    // The request of another processor can end before it has the state.
    if (loading.has(key)) {
      const text = await loading.get(key).catch(() => undefined);
      if (text !== undefined) return text;
    }
    const loaded = (async () => (await load())?.state)();
    loading.set(key, loaded);
    let text;
    try {
      text = await loaded;
    } finally {
      if (loading.get(key) === loaded) loading.delete(key);
    }
    if (text === undefined) return undefined;
    // An erased document must not stay here for longer than a moment.
    timer ??= setTimeout(() => {
      states.clear();
      length = 0;
      timer = undefined;
    }, time);
    timer.unref?.();
    if (states.has(key) || text.length > limit) return text;
    states.set(key, text);
    length += text.length;
    for (const [oldest, { length: size }] of states) {
      if (length <= limit) break;
      states.delete(oldest);
      length -= size;
    }
    return text;
  };
}

// Shared by the Node adapter and the Connect owner. A session never
// outlives its trusted package or its authenticated Reactor.
// With `batches`, the tables of the package keep the position of a processor in
// the same transaction as its rows.
export function processorSession({ create, call, batches }) {
  let factory;
  const driveRecords = new Map();
  const attempts = new Map();
  /** A name for each processor object, because drives with the same one take
   * turns. It is the first place of the object, so it means the same after the
   * process started again. */
  const names = new WeakMap();
  const recent = recentStates();
  /** Make something once for all requests. It can fail only because the time of
   * one request is over, so each other one then tries it itself. */
  async function once(key, known, make) {
    while (attempts.has(key)) await attempts.get(key).catch(() => {});
    if (known()) return known();
    const attempt = make().finally(() => attempts.delete(key));
    attempts.set(key, attempt);
    return attempt;
  }
  const prepare = (request) =>
    once(
      "factory",
      () => factory,
      async () => {
        const made = await create(request);
        if (typeof made !== "function")
          throw new TypeError("Expected a processor factory");
        return (factory = made);
      },
    );
  /** The records of a drive. */
  function recordsFor(request) {
    const key = keyOf(request.drive);
    return once(
      key,
      () => driveRecords.get(key),
      () => makeRecords(request, key),
    );
  }
  async function makeRecords(request, key) {
    const header = request.drive;
    const processorFactory = await prepare(request);
    const records = await processorFactory(header, request.app);
    if (!Array.isArray(records))
      throw new TypeError("Expected an array of ProcessorRecord");
    const ids = new Set();
    for (const record of records) {
      if (!record?.processor?.onOperations || !record?.processor?.onDisconnect)
        throw new TypeError("Processor lifecycle missing");
      if (record.id && ids.has(record.id))
        throw new Error("Duplicate processor id " + record.id);
      if (record.id) ids.add(record.id);
      for (const label of [record.id, record.name])
        if (label != null && typeof label !== "string")
          throw new TypeError("Invalid processor name");
      if (
        record.replayState &&
        !["latest", "collapse", "operations", "exact"].includes(
          record.replayState,
        )
      )
        throw new Error("Unknown replay mode");
      if (
        record.startFrom &&
        !["current", "beginning"].includes(record.startFrom)
      )
        throw new Error("Unknown processor start position");
      for (const key of ["documentId", "documentType", "branch", "scope"]) {
        const value = record.filter?.[key];
        if (
          value !== undefined &&
          !(Array.isArray(value) && value.every((v) => typeof v === "string"))
        )
          throw new Error("Invalid " + key + " filter");
      }
    }
    for (const [index, { processor }] of records.entries())
      if (!names.has(processor))
        names.set(processor, JSON.stringify([header.id, header.branch, index]));
    driveRecords.set(key, records);
    return records;
  }
  const failure = (error) => ({
    error:
      (error instanceof Error ? error.message : String(error)) ||
      "unknown error",
  });
  const slotOf = (records, slot) => records.find((_, n) => String(n) === slot);
  // The record as TypeScript describes it. Rust keeps its position, selects
  // its operations and decides when it runs.
  function describe(records) {
    return records.map((record, index) => {
      const { processor } = record;
      const scope = processor.clearScope;
      const shares = records.flatMap((other, n) =>
        other.processor === processor ||
        (scope != null && other.processor.clearScope === scope)
          ? [String(n)]
          : [],
      );
      return {
        slot: String(index),
        index,
        name: record.name ?? record.id ?? null,
        filter: record.filter ?? {},
        current: record.startFrom === "current",
        clearable: shares.every(
          (n) => typeof slotOf(records, n).processor.clear === "function",
        ),
        onPurge: typeof processor.onPurge === "function",
        shares,
        object: names.get(processor),
      };
    });
  }
  // A state that cannot be read now rejects the request, and the host tries
  // it again. Only an error of the handler itself is an answer.
  async function materialize(record, rows) {
    const current = new Map();
    const operations = [];
    for (const { operation, context, replay } of rows) {
      const { documentId: id, ordinal, branch, scope } = context;
      const mode = replay ? (record.replayState ?? "latest") : "exact";
      const entry = { operation, context: { ...context } };
      if (mode !== "operations" && operation.action.type !== "PURGE_DOCUMENT") {
        let state;
        if (mode === "exact") {
          state = await recent(JSON.stringify([id, branch, ordinal]), () =>
            call("processorState", { id, branch, ordinal }),
          );
        } else {
          const key = JSON.stringify([id, branch]);
          if (!current.has(key))
            current.set(key, call("processorState", { id, branch }));
          const document = await current.get(key);
          if (
            mode === "collapse" &&
            document?.indexes?.[scope] > operation.index + 1
          )
            continue;
          state = document?.state;
        }
        if (state) entry.context.resultingState = state;
      }
      operations.push(entry);
    }
    return operations;
  }
  /** The processors that work now, with the names that the host has for them. */
  const busy = new WeakMap();
  /** How many operations of a processor fit into the time of a transaction. */
  const sizes = new WeakMap();
  /** Deliver operations whose rows and position the tables keep together. */
  async function keep(record, { rows, purged, position }) {
    const { processor } = record;
    const { check, head, last, ...mark } = position;
    let after = 0;
    if (check) {
      after = await batches.position(mark);
      if (after > head)
        return failure(
          "The tables have operations that this server does not have, for example after a restore. Clear and replay the processor",
        );
      // An earlier delivery kept its rows, and its answer was lost.
      if (after >= last) return { delivered: 0 };
    }
    const ordinal = ({ context }) => context.ordinal;
    const operations = await materialize(
      record,
      rows.filter((row) => ordinal(row) > after),
    );
    const total = operations.length;
    do {
      const size = Math.min(sizes.get(processor) ?? total, operations.length);
      const part = operations.slice(0, size);
      const end = size === operations.length ? last : ordinal(part.at(-1));
      const range = { first: part.length ? ordinal(part[0]) : last, last: end };
      const { error, late, conflict } = await batches.run(
        { ...mark, ...range },
        async () => {
          if (part.length) await processor.onOperations(part);
          if (purged !== undefined) await processor.onPurge?.(purged);
        },
      );
      if (late && size > 1) {
        // The time of this delivery is nearly over. The host sends the
        // operations again, and then they come in smaller parts.
        sizes.set(processor, Math.ceil(size / 2));
        throw error;
      }
      if (error) return { ...failure(error), conflict };
      operations.splice(0, size);
    } while (operations.length);
    return { delivered: total };
  }
  async function deliver(request) {
    let record;
    try {
      record = slotOf(await recordsFor(request), request.slot);
    } catch (error) {
      return failure(error);
    }
    if (!record) return failure("The factory no longer makes this processor");
    // A deadline ends the wait, but the handler may still be running. Never
    // run it a second time meanwhile. After the start of a new process, the host
    // can also have two names for one object. It learns the name in use here.
    const { processor } = record;
    if (busy.has(processor))
      return {
        ...failure("ProcessorBusy: an earlier delivery is still running"),
        busy: busy.get(processor),
      };
    busy.set(processor, request.object ?? names.get(processor));
    try {
      if (request.position && batches) return await keep(record, request);
      const operations = await materialize(record, request.rows);
      try {
        // Acknowledgement and cursor persistence follow the awaited call. A
        // processor may receive these same operations again after a crash.
        if (operations.length) await record.processor.onOperations(operations);
        if (request.purged !== undefined)
          await record.processor.onPurge?.(request.purged);
        return { delivered: operations.length };
      } catch (error) {
        return failure(error);
      }
    } finally {
      busy.delete(record.processor);
    }
  }
  const keyOf = ({ id, branch }) => JSON.stringify([id, branch]);
  async function closeDrive({ drive }) {
    const records = driveRecords.get(keyOf(drive)) ?? [];
    driveRecords.delete(keyOf(drive));
    let failed;
    for (const processor of new Set(records.map((r) => r.processor))) {
      try {
        await processor.onDisconnect();
      } catch (error) {
        failed ??= failure(error);
      }
    }
    return failed ?? {};
  }
  /** Clear one group of processors, or without a drive all of them. */
  async function clear({ drive, slots }) {
    try {
      if (!drive) {
        await lifecycle("clear");
        return {};
      }
      const records = driveRecords.get(keyOf(drive)) ?? [];
      const scopes = new Set();
      const members = records.filter((_, n) => slots.includes(String(n)));
      for (const processor of new Set(members.map((r) => r.processor))) {
        const scope = processor.clearScope;
        if (scope != null && scopes.has(scope)) continue;
        if (scope != null) scopes.add(scope);
        await processor.clear();
      }
      return {};
    } catch (error) {
      return failure(error);
    }
  }
  async function lifecycle(method) {
    const handled = new Set();
    for (const records of driveRecords.values()) {
      const scopes = new Set();
      for (const { processor } of records) {
        if (handled.has(processor)) continue;
        if (method === "clear" && processor.clearScope != null) {
          if (scopes.has(processor.clearScope)) continue;
          scopes.add(processor.clearScope);
        }
        handled.add(processor);
        if (typeof processor[method] === "function") await processor[method]();
      }
    }
    if (method === "onDisconnect") {
      driveRecords.clear();
      factory = undefined;
    }
  }

  return {
    prepare,
    deliver,
    closeDrive,
    clear,
    lifecycle,
    async openDrive(request) {
      try {
        return { records: describe(await recordsFor(request)) };
      } catch (error) {
        return failure(error);
      }
    },
  };
}
