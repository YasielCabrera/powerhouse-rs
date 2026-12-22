// Adapter for @powerhousedao/shared/processors. Module and factory lifetime
// match a worker. Individual drive instances are cached until disconnect.
function fullClient() {
  async function applied(h) {
    const written = await h;
    const receipt = await written.readable;
    if (receipt.job.result?.allApplied === false)
      throw Object.assign(new Error("OperationRejectedError"), {
        actions: receipt.job.result.actions,
      });
    return written.document();
  }
  const docMethods = [
    "create",
    "createEmpty",
    "upgradeDocument",
    "execute",
    "undo",
    "redo",
    "rename",
    "setPreferredEditor",
    "addRelationship",
    "updateRelationship",
    "removeRelationship",
  ];
  const drives = { ...read.drives };
  for (const kind of Object.keys(write.drives)) {
    drives[kind] = (...args) => applied(write.drives[kind](...args));
  }
  const client = {
    ...read,
    read,
    drives: Object.freeze(drives),
    get write() {
      return clients.write;
    },
    createDocumentInDrive: drives.addFile,
    isDocumentIdTaken: write.isDocumentIdTaken,
    evaluateActions: write.evaluateActions,
    undoRedoAvailability: write.undoRedoAvailability,
    undoRedoTargets: write.undoRedoTargets,
    executeBatch: async (...args) => ({
      jobs: (await write.executeBatch(...args)).jobs,
    }),
    executeAsync: async (...args) =>
      (await (await write.execute(...args)).written).job,
    deleteDocument: async (...args) => {
      await (
        await write.deleteDocument(...args)
      ).readable;
    },
    deleteDocuments: async (...args) => {
      await Promise.all(
        (await write.deleteDocuments(...args)).map((h) => h.readable),
      );
    },
    loadBatch: write.loadBatch,
    moveRelationship: async (...args) => {
      const { removed, added } = await write.moveRelationship(...args);
      return {
        source: await removed.document(),
        target: await added.document(),
      };
    },
  };
  for (const k of docMethods)
    client[k] = (...args) => applied(write[k](...args));
  for (const k of ["create", "createEmpty"]) {
    client[k + "Async"] = async (...args) => ({
      jobs: { create: (await (await write[k](...args)).written).job },
    });
  }
  return Object.freeze(client);
}

async function hostModule(request) {
  const client = fullClient();
  async function result(commit, created = false) {
    const handle = await commit;
    const { job } = await handle.readable;
    return {
      id: job.id,
      status: job.status,
      ...(created ? { documentId: handle.documentId } : {}),
    };
  }
  const dispatch = {
    execute: (...args) => result(clients.write.execute(...args)),
    createInDrive: (...args) =>
      result(clients.write.drives.addFile(...args), true),
    deleteDocument: (...args) => result(clients.write.deleteDocument(...args)),
  };
  return {
    read,
    client,
    dispatch,
    processorApp: request.app,
    ...packageServices(),
    attachments,
    host: {
      key: request.key,
      address: request.address ?? null,
      requiresPerson: false,
    },
    config: new Map(Object.entries(config.config ?? {})),
    getReadModel(name) {
      if (name === "document" || name === "document-view") return read;
      throw new Error('Unavailable read model "' + name + '"');
    },
  };
}

const {
  deliver,
  openDrive,
  lifecycle: processorLifecycle,
  prepare: prepareFactory,
} = processorSession({
  call,
  create: async (request) => component(await hostModule(request)),
});
