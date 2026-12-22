// Shared by the Node adapter and the Connect owner. A session never
// outlives its trusted package or its authenticated Reactor.
export function processorSession({ create, call }) {
  let processorFactory;
  const driveRecords = new Map();
  async function prepare(request) {
    const factory = await create(request);
    if (typeof factory !== "function")
      throw new TypeError("Expected a processor factory");
    processorFactory = factory;
  }
  async function recordsFor(request) {
    const header = request.drive;
    if (!processorFactory) await prepare(request);
    const key = JSON.stringify([header.id, header.branch]);
    let records = driveRecords.get(key);
    if (!records) {
      records = await processorFactory(header, request.app);
      if (!Array.isArray(records))
        throw new TypeError("Expected an array of ProcessorRecord");
      const ids = new Set();
      for (const record of records) {
        if (
          !record?.processor?.onOperations ||
          !record?.processor?.onDisconnect
        )
          throw new TypeError("Processor lifecycle missing");
        if (record.id && ids.has(record.id))
          throw new Error("Duplicate processor id " + record.id);
        if (record.id) ids.add(record.id);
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
          if (value !== undefined && !Array.isArray(value))
            throw new Error("Invalid " + key + " filter");
        }
      }
      driveRecords.set(key, records);
    }
    return records;
  }
  function matches(filter = {}, ctx) {
    for (const key of ["documentId", "documentType", "branch", "scope"]) {
      const values = filter[key];
      if (!values?.length || (key === "documentId" && values.includes("*")))
        continue;
      if (!values.includes(ctx[key])) return false;
    }
    return true;
  }
  async function deliver(request) {
    const row = request.row;
    const { documentId: id, ordinal, branch, scope } = row.context;
    const records = await recordsFor(request);
    let latest,
      exact,
      sent = 0;
    for (const record of records) {
      if (!matches(record.filter, row.context)) continue;
      if (record.startFrom === "current" && ordinal <= request.installedAt)
        continue;
      const mode = request.replay ? (record.replayState ?? "latest") : "exact";
      const entry = structuredClone(row);
      if (mode !== "operations") {
        let document;
        if (mode === "exact")
          document = exact ??= await call("processorState", {
            id,
            branch,
            ordinal,
          });
        else document = latest ??= await call("processorState", { id, branch });
        if (
          mode === "collapse" &&
          document?.indexes?.[scope] > row.operation.index + 1
        )
          continue;
        if (document)
          entry.context.resultingState = JSON.stringify(document.state);
      }
      // Acknowledgement and cursor persistence follow the awaited call. A
      // processor may receive this same operation again after a crash.
      await record.processor.onOperations([entry]);
      sent++;
    }
    return sent;
  }
  async function processorLifecycle(method, id) {
    const handled = new Set();
    for (const [key, records] of driveRecords) {
      const scopes = new Set();
      const drop =
        method === "onDisconnect" ||
        (method === "onPurge" && JSON.parse(key)[0] === id);
      for (const { processor } of records) {
        if (handled.has(processor)) continue;
        if (method === "clear" && processor.clearScope != null) {
          if (scopes.has(processor.clearScope)) continue;
          scopes.add(processor.clearScope);
        }
        handled.add(processor);
        if (typeof processor[method] === "function")
          await processor[method](...(id === undefined ? [] : [id]));
        if (drop && method !== "onDisconnect") await processor.onDisconnect();
      }
      if (drop) driveRecords.delete(key);
    }
    return true;
  }

  return {
    prepare,
    deliver,
    lifecycle: processorLifecycle,
    async openDrive(request) {
      await recordsFor(request);
      return true;
    },
  };
}
