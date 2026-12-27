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
      return writeClient();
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
  // As in TypeScript, a write returns when its job is accepted. A processor
  // that needs the result waits for the job with read.waitForJob.
  async function accepted(method, args, created = false) {
    if (!local.getStore()?.write)
      throw new Error(
        "FORBIDDEN: dispatch works only inside onOperations, and the processor needs the option allowDispatch: true",
      );
    const answer = await call(method, { ...args, accepted: true });
    const { job, documentId } = Array.isArray(answer) ? answer[0] : answer;
    return {
      id: job.id,
      status: job.status,
      ...(created ? { documentId } : {}),
    };
  }
  const dispatch = {
    execute: (id, branch, actions) =>
      accepted("execute", { id, branch, actions }),
    createInDrive: (id, document, parent) =>
      accepted("drive.addFile", { id, document, parent }, true),
    deleteDocument: (id, propagate) =>
      accepted("delete", { ids: [id], propagate }),
  };
  return {
    read,
    client,
    dispatch,
    processorApp: request.app,
    ...packageServices(),
    attachments,
    host: request.host,
    config: new Map(Object.entries(config.config ?? {})),
    getReadModel: (name) => processorReadModel(name, read),
  };
}

const {
  deliver,
  openDrive,
  closeDrive,
  clear: clearProcessors,
  lifecycle: processorLifecycle,
  prepare: prepareFactory,
} = processorSession({
  call,
  batches: tables() && tableBatches,
  create: async (request) => component(await hostModule(request)),
});
