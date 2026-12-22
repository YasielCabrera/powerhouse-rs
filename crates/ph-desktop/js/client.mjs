import { DocumentCache, createPHStore } from "@powerhousedao/reactor-browser";
import {
  defineDocumentModel,
  defineDocumentModelFamily,
  materialize,
  ph,
} from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";
import { materializeHostModels } from "../../ph-model-wasm/js/materialize.mjs";

function metadata(models) {
  // Reuse the same compiler as the Wasm and Node hosts to generate real
  // action builders and module metadata. A synchronous reducer cannot call
  // through async IPC. The authoritative reduction happens on write.
  return materializeHostModels(
    (request) => {
      if (request.method === "describe") return { abi: 1, models };
      throw new Error(
        "This operation runs inside the native Reactor. Dispatch the action through the client.",
      );
    },
    {
      defineDocumentModel,
      defineDocumentModelFamily,
      materialize,
      ph,
      defineScalar,
      z,
    },
  );
}
function range({ cursor = "", limit = 100 } = {}) {
  const offset = Number(cursor);
  if (
    !Number.isSafeInteger(offset) ||
    offset < 0 ||
    !Number.isInteger(limit) ||
    limit < 1 ||
    limit > 1000
  )
    throw new RangeError("Invalid page");
  return { offset, limit };
}
function page(items, options) {
  const { offset, limit } = range(options);
  const end = offset + limit;
  return {
    results: items.slice(offset, end),
    totalCount: items.length,
    ...(end < items.length ? { nextCursor: String(end) } : {}),
  };
}
const noop = () => {};
const immutable = () => noop;
export function snapshotStore(packet, editor, send, attachmentService) {
  const {
    document,
    drive,
    driveDocuments = [],
    nodes = [],
    folderId,
    models,
    user,
  } = packet;
  const { id, branch } = document.header;
  const did = drive?.header.id;
  const byId = new Map(nodes.map((n) => [n.id, n]));
  const docs = [document, ...driveDocuments, ...(drive ? [drive] : [])];
  const entries = new Map(docs.map((d) => [d.header.id, d]));
  const get = async (identifier) => {
    const found =
      entries.get(identifier) ?? docs.find((d) => d.header.slug === identifier);
    if (!found) throw new Error("Document unavailable to this editor");
    return found;
  };
  const getMany = async (ids) => Promise.all(ids.map((k) => get(k)));
  function selected(identifier, requestedBranch) {
    if (identifier !== id || (requestedBranch && requestedBranch !== branch))
      throw new Error(
        "Editor access is limited to the selected document and branch",
      );
  }
  function currentDrive(identifier) {
    if (!drive || identifier !== did)
      throw new Error("Drive unavailable to this editor");
  }
  const query = async (method, options = {}) =>
    (await send("query", { query: { method, ...options } })).result;
  const drives = {
    async listNodes(identifier, parent, options) {
      currentDrive(identifier);
      return page(
        nodes.filter(
          (n) => parent === undefined || parent === (n.parentFolder ?? null),
        ),
        options,
      );
    },
    async getNode(identifier, nodeId) {
      currentDrive(identifier);
      return byId.get(nodeId);
    },
  };
  const read = {
    get,
    getMany,
    drives,
    subscribe: immutable,
    async find(filter = {}, _view, options) {
      const { type, parentId, branch } = filter;
      return page(
        docs.filter(
          (d) =>
            (!type || d.header.documentType === type) &&
            (!branch || branch === d.header.branch) &&
            (!parentId || (parentId === did && byId.has(d.header.id))),
        ),
        options,
      );
    },
    async getOperations(identifier, view = {}, filter = {}, options, signal) {
      signal?.throwIfAborted();
      selected(identifier, view?.branch);
      const result = await query("operations", {
        filter: {
          ...filter,
          scopes: view?.scopes ?? filter?.scopes,
          effective: true,
        },
        ...range(options),
      });
      signal?.throwIfAborted();
      return result;
    },
    async evaluateActions(identifier, target, candidates, subject) {
      selected(identifier, target);
      if (subject !== undefined)
        throw new Error("An editor cannot impersonate another subject");
      return query("evaluate", { candidates });
    },
    async describe(identifier, target) {
      selected(identifier, target);
      return query("describe");
    },
    async getUndoRedoAvailability(identifier, target, scope = "global") {
      selected(identifier, target);
      return query("undoRedo", { scope });
    },
  };
  const write = {
    async execute(identifier, target, actions) {
      selected(identifier, target);
      const reply = await send("dispatch", { actions });
      const { receipt } = reply;
      const readable = Promise.resolve(receipt);
      return {
        jobId: receipt.job.id,
        jobIds: [receipt.job.id],
        documentId: id,
        branch,
        written: readable,
        readable,
        document: async () => reply.document,
      };
    },
  };
  const client = { ...read, read, write };
  const pkg = { ...metadata(models), editors: [editor] };
  const registry = {
    getModule(type, version) {
      return pkg.documentModels
        .filter(
          (m) =>
            m.documentModel.global.id === type &&
            (version === undefined || m.version === version),
        )
        .at(-1);
    },
    getModules: () => pkg.documentModels,
  };
  return createPHStore({
    attachmentService,
    documentCache: new DocumentCache(read),
    reactorClient: client,
    fullReactorClient: client,
    reactorClientModule: {
      client,
      reactorModule: { documentModelRegistry: registry },
    },
    vetraPackageManager: { packages: [pkg], subscribe: immutable },
    renown: { user, status: user ? "authorized" : "initial", on: immutable },
    drives: drive ? [drive] : [],
    selectedNodeId: id,
    selectedDriveId: did,
    driveNodes: drive
      ? new Map([[did, { byId, nodes, loaded: "all" }]])
      : new Map(),
    selectedFolder: byId.get(folderId),
  });
}
