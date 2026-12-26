// One part of a package: a subgraph, a processor, a job, a plugin or a piece.
// `session.mjs` has what the parts of one process share.
const listeners = new Map();
const subscriptions = new Map();
function subscription(stream) {
  if (!Number.isSafeInteger(stream))
    throw new Error("Invalid subscription stream");
  let slot = subscriptions.get(stream);
  if (!slot) subscriptions.set(stream, (slot = {}));
  return slot;
}
async function closeSubscription(stream) {
  const slot = subscriptions.get(stream);
  subscriptions.delete(stream);
  for (const [id, listener] of listeners)
    if (listener.stream === stream) listeners.delete(id);
  slot?.controller?.abort();
  const cleanup = async () => {
    try {
      await slot?.iterator?.return?.();
    } catch (error) {
      console.error(error);
    }
  };
  // A generator that waits for something else ends later, or never.
  let timer;
  const late = new Promise((resolve) => (timer = setTimeout(resolve, 1000)));
  await Promise.race([cleanup(), late]);
  clearTimeout(timer);
}
/**
 * Run work with the rights of the current request, whoever calls it later. The
 * streams of a package share its memory, so the listener of one stream can run
 * inside a request of another caller. A stream has one scope for all of its
 * time, so a callback does not need to wait for the calls that it starts.
 */
function owner() {
  const own = local.getStore();
  return (work) => {
    const live = subscriptions.get(own.stream)?.scope;
    const scope = live?.active ? live : own;
    if (!scope.active) throw new RequestEnded();
    return local.getStore() === scope ? work() : local.run(scope, work);
  };
}
/** The same for a function in an answer. Code without a caller has no rights. */
function answerOwner() {
  return local.getStore()?.access?.caller ? owner() : (work) => work();
}
function bound(services, run) {
  const members = Object.entries(services).map(([name, value]) => [
    name,
    typeof value === "function"
      ? (...args) => run(() => value(...args))
      : bound(value, run),
  ]);
  return Object.freeze(Object.fromEntries(members));
}
/**
 * The scope of listeners that belong to no request. It has the rights of the
 * setup for as long as the process runs. The server answers its calls apart
 * from those of the requests.
 */
const background = {
  id: 0,
  part: 0,
  background: true,
  active: true,
  write: false,
  access: null,
  controller: new AbortController(),
};
let component, graph, kind, config;
// Wait for this request's outstanding host calls, whatever their outcome.
async function drainCalls() {
  const id = local.getStore().id;
  const mine = () => [...pending.values()].filter((item) => item.id === id);
  while (mine().length)
    await Promise.allSettled(mine().map((item) => item.settled));
}
// A processor may start a host call without awaiting it, or fail before one
// ends. Its own answer counts.
async function settled(answer) {
  try {
    return await answer;
  } finally {
    await drainCalls();
  }
}
async function paged(method, args) {
  const run = answerOwner();
  const result = await call(method, args);
  if (result.nextCursor) {
    const paging = { ...result.options, cursor: result.nextCursor };
    result.next = () => run(() => paged(method, { ...args, paging }));
  }
  return result;
}
let modelRuntime;
async function modules(type) {
  const invokeModel = hostModels();
  const request = local.getStore();
  const cache = (request.families ??= new Map());
  if (cache.has(type)) return cache.get(type);
  const [metadata, runtime, scalars, zod] = await Promise.all([
    call("describeModels", { type }),
    import(modelRuntime ?? "document-model"),
    import(
      modelRuntime
        ? import.meta.resolve("document-model/scalars", modelRuntime)
        : "document-model/scalars"
    ),
    import("zod"),
  ]);
  const invoke = (payload, errors) => {
    if (payload.method === "describe") return metadata;
    const { value, error } = invokeModel({
      type,
      version: metadata.models[payload.index].version,
      payload,
    });
    if (error) {
      if (error.kind === "domain" && errors?.has(error.code))
        throw serverError(
          error.message,
          undefined,
          new (errors.get(error.code))(error.message),
        );
      throw Object.assign(serverError(error.message), {
        kind: error.kind,
        errorCode: error.code,
      });
    }
    return value;
  };
  const { documentModels } = materializeHostModels(invoke, {
    ...runtime,
    defineScalar: scalars.defineScalar,
    z: zod.z,
  });
  cache.set(type, documentModels);
  return documentModels;
}
async function modelAt(type, version) {
  const family = await modules(type);
  const module =
    version === undefined
      ? family.at(-1)
      : family.find((m) => m.version === version);
  if (!module)
    throw new Error("ModelUnavailable: " + type + " version " + version);
  return module;
}
async function modelPage(namespace, paging) {
  const run = answerOwner();
  const page = await call("modulePage", { namespace, paging });
  const results = [];
  for (const [type, version] of page.results)
    results.push(await modelAt(type, version));
  if (page.nextCursor)
    page.next = () =>
      run(() =>
        modelPage(namespace, { ...page.options, cursor: page.nextCursor }),
      );
  return { ...page, results };
}
const read = {
  subscribe(search, callback, view) {
    if (typeof callback !== "function")
      throw new TypeError("A document listener needs a callback");
    const listener = nextNumber();
    const { stream } = local.getStore();
    const args = { listener, search: search ?? {}, view };
    documentFeed("events.open", args, subscriptions.get(stream)?.fail);
    listeners.set(listener, { callback, stream });
    const run = owner();
    return () => {
      // The end of a stream closes its listeners, here and in the server.
      if (!listeners.delete(listener)) return;
      try {
        run(() => documentFeed("events.close", { listener }));
      } catch (error) {
        if (!(error instanceof RequestEnded)) throw error;
      }
    };
  },
  drives: Object.freeze({
    getNode: (id, node) => call("drive.get", { id, node }),
    listNodes: (id, parent, paging) =>
      paged("drive.list", { id, parent, paging }),
  }),
  getDocumentModelModules: modelPage,
  getDocumentModelModule: (type) => modelAt(type),
  getDocumentModelModuleForDocument: (doc) =>
    modelAt(doc.header.documentType, doc.state.document?.version),
  newDocument: (model, options) => call("draft", { model, options }),
  getCreateSignaturePolicy: () => call("signaturePolicy"),
  getCreateProtocolVersions: (options) => call("protocolVersions", { options }),
  waitForJob: async (job, signal) => {
    let info = await read.getJobStatus(typeof job === "string" ? job : job.id);
    while (!["READ_READY", "FAILED"].includes(info.status)) {
      signal?.throwIfAborted();
      await new Promise((r) => setTimeout(r, 20));
      info = await read.getJobStatus(info.id);
    }
    return info;
  },
  get: (id, view, _, consistencyToken) =>
    call("get", { id, view, consistencyToken }),
  getMany: (ids, view, _, consistencyToken) =>
    call("getMany", { ids, view, consistencyToken }),
  resolveIdOrSlug: async (...args) => (await read.get(...args)).header.id,
  getJobStatus: (id) => call("getJobStatus", { id }),
  find: (search, view, paging, _, consistencyToken) =>
    paged("find", { search, view, paging, consistencyToken }),
  isServed: (id, view) => call("isServed", { id, view }),
  getOperations: (id, view, filter, paging) =>
    paged("getOperations", { id, view, filter, paging }),
  getDefinitions: (namespace, paging) =>
    paged("definitions", { namespace, paging }),
};
for (const direction of ["Incoming", "Outgoing"]) {
  for (const edges of [true, false]) {
    read["get" + direction + (edges ? "RelationshipEdges" : "Relationships")] =
      (id, kind, view, paging, _, consistencyToken) =>
        paged("relationships", {
          id,
          kind,
          view,
          paging,
          consistencyToken,
          incoming: direction === "Incoming",
          edges,
        });
  }
}
Object.freeze(read);
async function handle(commit) {
  const run = answerOwner();
  const receipt = await commit;
  return {
    jobId: receipt.jobId,
    jobIds: receipt.jobIds ?? (receipt.jobId ? [receipt.jobId] : []),
    documentId: receipt.documentId,
    branch: receipt.branch,
    ...(receipt.nodeId ? { nodeId: receipt.nodeId } : {}),
    written: Promise.resolve(receipt),
    readable: Promise.resolve(receipt),
    document: (view, signal) =>
      run(() =>
        read.get(
          receipt.documentId,
          { branch: receipt.branch, ...view },
          signal,
          receipt.token,
        ),
      ),
  };
}
async function batch(request) {
  const { jobs } = await call("batch", request);
  const handles = Object.create(null),
    receipts = Object.create(null);
  for (const [key, job] of Object.entries(jobs)) {
    const receipt = (receipts[key] = {
      jobId: job.id,
      documentId: job.documentId,
      branch: job.branch,
      token: job.consistencyToken,
      job,
    });
    handles[key] = await handle(receipt);
    if (job.status === "FAILED") {
      const failed = Promise.reject(
        serverError(job.error ?? "Failed job", job.errorName),
      );
      failed.catch(() => {});
      handles[key].written = handles[key].readable = failed;
      handles[key].document = () => failed;
    }
  }
  const ready = Promise.all(Object.values(handles).map((h) => h.readable)).then(
    () => receipts,
  );
  ready.catch(() => {});
  return { handles, jobs, written: ready, readable: ready };
}
const write = Object.freeze({
  drives: Object.freeze({
    create: (input) => handle(call("drive.create", { input })),
    addFile: (id, document, parent) =>
      handle(call("drive.addFile", { id, document, parent })),
    addFolder: (id, name, parent) =>
      handle(call("drive.addFolder", { id, name, parent })),
    removeNode: (id, node) => handle(call("drive.remove", { id, node })),
    renameNode: (id, node, name) =>
      handle(call("drive.rename", { id, node, name })),
    setPreferredEditorOnNode: (id, editor) =>
      handle(call("editor", { id, editor })),
    moveNode: (id, node, parent) =>
      handle(call("drive.move", { id, node, parent })),
    copyNode: (id, node, parent, _, options) =>
      handle(call("drive.copy", { id, node, parent, options })),
  }),
  isDocumentIdTaken: (id) => call("taken", { id }),
  describe: (id, branch) => call("describe", { id, branch }),
  evaluateActions: (id, branch, candidates, subject) =>
    call("evaluate", { id, branch, candidates, subject }),
  create: (document, parentIdentifier) =>
    handle(call("create", { document, options: { parentIdentifier } })),
  createEmpty: (model, options) => handle(call("create", { model, options })),
  upgradeDocument: (id, version, options) =>
    handle(call("upgrade", { id, version, options })),
  execute: (id, branch, actions) =>
    handle(call("execute", { id, branch, actions })),
  executeBatch: batch,
  loadBatch: (request) => call("loadBatch", request),
  undo: (id, scope, branch) => handle(call("undo", { id, scope, branch })),
  redo: (id, scope, branch) => handle(call("redo", { id, scope, branch })),
  undoRedoTargets: (id, scope, view) => call("targets", { id, scope, view }),
  undoRedoAvailability: async (id, scope, branch) => {
    const { undoTarget, redoTarget } = await call("targets", {
      id,
      scope,
      branch,
    });
    return { canUndo: !!undoTarget, canRedo: !!redoTarget };
  },
  rename: (id, name, branch) => handle(call("rename", { id, name, branch })),
  setPreferredEditor: (id, editor, branch) =>
    handle(call("editor", { id, editor, branch })),
  addRelationship: (id, target, kind, metadata, branch) =>
    handle(
      call("relationship", {
        id,
        target,
        kind,
        metadata,
        branch,
        mutation: "ADD_RELATIONSHIP",
      }),
    ),
  updateRelationship: (id, target, kind, metadata, branch) =>
    handle(
      call("relationship", {
        id,
        target,
        kind,
        metadata,
        branch,
        mutation: "UPDATE_RELATIONSHIP",
      }),
    ),
  removeRelationship: (id, target, kind, branch) =>
    handle(
      call("relationship", {
        id,
        target,
        kind,
        branch,
        mutation: "REMOVE_RELATIONSHIP",
      }),
    ),
  moveRelationship: async (id, destination, target, kind, branch) => {
    const { removed, added } = await call("moveRelationship", {
      id,
      destination,
      target,
      kind,
      branch,
    });
    return { removed: await handle(removed), added: await handle(added) };
  },
  deleteDocument: async (id, propagate) =>
    handle((await call("delete", { ids: [id], propagate }))[0]),
  deleteDocuments: async (ids, propagate) =>
    Promise.all((await call("delete", { ids, propagate })).map(handle)),
});
function writeClient() {
  if (!local.getStore()?.write)
    throw serverError("write client requires a mutation", "FORBIDDEN");
  return write;
}
/** The clients of `ctx`, with the rights of its caller only. */
function callerClients() {
  const run = owner();
  let reads, writes;
  return Object.freeze({
    get read() {
      return (reads ??= bound(read, run));
    },
    get write() {
      return (writes ??= bound(run(writeClient), run));
    },
  });
}
function select(source, path) {
  let value = source;
  for (const part of path.split(".")) {
    if (!part || !Object.hasOwn(value, part))
      throw new Error("Missing export " + path);
    value = value[part];
  }
  return value;
}
async function initialize(req) {
  if (req.network) limitHosts(req.network);
  const entry = resolveEntry(req.specifier, false);
  modelRuntime = prepareSources(entry, req.approvedSources);
  const module = await import(entry);
  component = select(module, req.export);
  kind = req.kind;
  background.id = req.background;
  background.part = local.getStore().part;
  // A processor writes documents with `dispatch` only.
  background.write = kind !== "processor";
  background.access = local.getStore().access;
  config = req.options ?? {};
  if (req.kind === "piece") {
    if (config.guardNetwork !== false)
      guardNetwork(config.allowAddresses ?? []);
    installHostFetch();
    return describePiece(component, config);
  }
  if (req.kind === "plugin") return openPlugin(req);
  httpScope = createScope(req);
  await openServices(req);
  if (req.kind === "subgraph") {
    const services = {
      options: config,
      path: config.path ?? "",
      ...(config.arguments ?? {}),
      ...subgraphServices(),
    };
    if (typeof component === "function") {
      graph = /^class\s/.test(Function.prototype.toString.call(component))
        ? new component(services)
        : await component(services);
    } else graph = component;
    if (!graph?.name || !graph.resolvers || !(graph.typeDefs ?? graph.sdl))
      throw new Error("Expected a named subgraph, typeDefs and resolvers");
    refuseEntities(graph.constructor);
    await graph.onSetup?.();
    return { ...(await describeGraph(graph, entry)), http: httpInventory() };
  }
  if (["processor", "job"].includes(req.kind)) {
    if (
      typeof component === "function" &&
      /^class\s/.test(Function.prototype.toString.call(component))
    )
      component = new component(config);
    await component.onSetup?.();
  }
  if (
    req.kind === "processor" &&
    req.key &&
    (req.export === "processorFactory" ||
      config.factory ||
      config.mode === "factory")
  ) {
    await prepareFactory({
      app: config.processorApp ?? "switchboard",
      host: req.host,
    });
  }
  return {
    name: config.name ?? component?.name ?? req.export,
    kind: typeof component,
    http: httpInventory(),
  };
}
async function dispatch({ request: q, user, write }) {
  const args = q.args ?? [];
  switch (q.method) {
    case "open":
      return initialize(q);
    case "ping":
      return true;
    case "notify": {
      const listener = listeners.get(q.listener);
      if (listener && listener.stream === q.stream)
        // Services of the subgraph itself use the scope of this request.
        await settled(listener.callback(q.event));
      return true;
    }
    case "changed":
      return analyticsChanged(q.sources);
    case "piece":
      return q.task === "connection"
        ? checkPieceAuth(component, q.context)
        : invokePiece(component, q, write);
    case "plugin":
      return runPlugin(q);
    case "pluginInventory":
      return pluginInventory();
    case "http":
      return runRoute(q, user);
    case "webhookPolicy":
      return hookPolicy(q);
    case "webhook":
      return runWebhook(q);
    case "close":
      listeners.clear();
      await Promise.all([...subscriptions.keys()].map(closeSubscription));
      await closePlugin();
      await processorLifecycle("onDisconnect");
      await (graph ?? component)?.onDisconnect?.();
      await closeServices();
      // An isolate can open this part once more.
      listeners.clear();
      subscriptions.clear();
      handlers.length = 0;
      endpoints.clear();
      analyticsListeners.clear();
      return true;
    case "invoke":
      if (typeof component !== "function") return component;
      return await component(...args);
    case "deliver":
      return settled(deliver(q));
    case "openDrive":
      return settled(openDrive(q));
    case "closeDrive":
      return settled(closeDrive(q));
    case "clearProcessor":
      return settled(clearProcessors(q));
    case "process": {
      const fn =
        typeof component === "function" ? component : component.process;
      if (!fn) throw new Error("Missing processor callback");
      return (await fn.call(component, q.delivery, q.state, config)) ?? q.state;
    }
    case "tick": {
      const fn = typeof component === "function" ? component : component.run;
      return fn.call(component, config);
    }
    case "unsubscribe":
      await closeSubscription(q.stream);
      return true;
    case "live":
      // The host ends this request with the stream.
      subscription(q.stream).scope = local.getStore();
      return new Promise((_, fail) => (subscription(q.stream).fail = fail));
    case "next": {
      const slot = subscriptions.get(q.stream);
      if (!slot?.iterator) throw new Error("No live subscription");
      const { iterator, resolver, parameters, field } = slot;
      const { done, value } = await iterator.next();
      if (done) return { done: true };
      const data = resolver.resolve
        ? await resolver.resolve(value, ...parameters)
        : (value?.[field] ?? value);
      return { done: false, value: data };
    }
    case "resolve":
    case "subscribe": {
      const f = q.field;
      const sourceGraph = q.pluginGraph
        ? pluginGraphs.get(q.pluginGraph)
        : graph;
      const resolver = sourceGraph?.resolvers[f.parentType]?.[f.field];
      if (!resolver)
        throw new Error("Unknown field " + f.parentType + "." + f.field);
      const ctx = refuseMembers(
        {
          user: user ?? undefined,
          clients: callerClients(),
          headers: q.headers,
          signal: local.getStore().controller.signal,
        },
        "ctx",
        ["db", "driveId"],
      );
      const info = {
        fieldName: f.field,
        parentType: { name: f.parentType },
        operation: {
          operation: write
            ? "mutation"
            : q.method === "subscribe"
              ? "subscription"
              : "query",
        },
        selection: f.selection,
        fieldNodes: [
          {
            kind: "Field",
            name: { kind: "Name", value: f.field },
            selectionSet: selectionSet(f.selection),
          },
        ],
      };
      const parameters = [f.arguments, ctx, info];
      if (q.method === "subscribe") {
        const slot = subscription(q.stream);
        if (slot.controller) throw new Error("Invalid subscription stream");
        Object.assign(slot, {
          controller: local.getStore().controller,
          resolver,
          parameters,
          field: f.field,
        });
        try {
          const source = await (resolver.subscribe ?? resolver)(
            f.parent,
            ...parameters,
          );
          slot.iterator = source[Symbol.asyncIterator]();
          if (slot.controller.signal.aborted) {
            await slot.iterator.return?.();
            throw new Error("Subscription cancelled");
          }
          return true;
        } catch (error) {
          await closeSubscription(q.stream);
          throw error;
        }
      }
      return await (resolver.resolve ?? resolver)(f.parent, ...parameters);
    }
    default:
      throw new Error("Unknown host method");
  }
}
function selectionSet(value) {
  return {
    kind: "SelectionSet",
    selections: (value ?? []).map((item) => ({
      kind: "Field",
      name: { kind: "Name", value: item.name },
      alias: item.alias ? { kind: "Name", value: item.alias } : undefined,
      selectionSet: item.selection?.length
        ? selectionSet(item.selection)
        : undefined,
    })),
  };
}
export { dispatch };
