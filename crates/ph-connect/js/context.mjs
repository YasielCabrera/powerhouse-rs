// The page side of ph_web::EditorContext. It forwards to the hooks and the
// client that a React editor uses, so the worker applies the same rights.
import { useEffect, useMemo, useState } from "react";
import { redo, undo, undoCapabilitiesOf } from "document-model";
import {
  addDocument,
  addFolder,
  deleteNode,
  getDriveNode,
  getUserPermissions,
  invalidateDriveNodes,
  markLocalDriveWrite,
  useAttachments,
  useNodeActions,
  useOpenNode,
  useReactorClient,
  useReactorClientModule,
  useSelectedDriveSafe,
  useSelectedFolder,
  useTheme,
  useUser,
  useUserPermissions,
} from "@powerhousedao/reactor-browser";

export const snapshot = ({ header, state }) =>
  JSON.stringify({ header, state });

// A new action. The session of the page adds the signature.
export const action = ({ type, scope, input }) => ({
  id: crypto.randomUUID(),
  timestampUtcMs: new Date().toISOString(),
  type,
  scope,
  input,
});

// Resolves with the document when every action applied.
export function submit(send, actions) {
  return new Promise((resolve, reject) => {
    const errors = (list) =>
      reject(Error(list.map((e) => e.message || String(e)).join(" ")));
    send(actions, errors, (result, outcome) => {
      if (outcome?.rejected?.length) return errors(outcome.rejected);
      resolve(result);
    });
  });
}

// Documents of base-reducer 3 retract an edit, and the client signs that. The
// older ones have an UNDO and a REDO action. The toolbar of Connect tells
// them apart in the same way.
function retracts({ header, operations }) {
  const create = operations?.document?.[0]?.action;
  const input = create?.type === "CREATE_DOCUMENT" ? create.input : undefined;
  return undoCapabilitiesOf(header, input)?.undo === "retraction";
}

// Two fast presses must not retract the same edit.
const presses = new Map();
function inOrder(id, press) {
  const run = (presses.get(id) ?? Promise.resolve()).then(press);
  const settled = run.catch(() => {});
  presses.set(id, settled);
  void settled.then(() => {
    if (presses.get(id) === settled) presses.delete(id);
  });
  return run;
}

function useUndo(doc, send) {
  const client = useReactorClient();
  const { id, revision } = doc.header;
  const signed = retracts(doc);
  const [found, setFound] = useState({});
  useEffect(() => {
    if (!client || !signed) return;
    let active = true;
    client.undoRedoAvailability(id, "global").then(
      ({ canUndo, canRedo }) => active && setFound({ id, canUndo, canRedo }),
      (error) => {
        console.error("Failed to read undo and redo availability:", error);
        if (active) setFound({});
      },
    );
    return () => {
      active = false;
    };
  }, [client, signed, id, revision.global, revision.document]);
  if (!signed)
    return {
      canUndo: Object.values(revision).some(Boolean),
      canRedo: !!doc.clipboard?.length,
      undo: () => submit(send, undo()),
      redo: () => submit(send, redo()),
    };
  const known = found.id === id;
  return {
    canUndo: known && found.canUndo,
    canRedo: known && found.canRedo,
    undo: () => client.undo(id, "global"),
    redo: () => client.redo(id, "global"),
  };
}

const nodeOf = ({ id, name, kind, parentFolder, documentType }) => ({
  id,
  name,
  kind,
  parentFolder,
  documentType,
});

// Changes the open drive as Connect does, so the rights and the names are the
// same as in its explorer. A refused change is an error. Connect asks before it
// deletes, and that dialog belongs to its own components: a component asks by
// itself.
function useNodeCalls(drive, client, full) {
  const actions = useNodeActions();
  const id = drive?.header.id;
  const open = () => {
    if (!id) throw Error("No drive is open");
    return id;
  };
  const whole = (what) => {
    if (!full)
      throw Error("This site cannot " + what + " in the `remote` mode");
  };
  const find = async (node) => {
    const found = await getDriveNode(open(), node, { refresh: true });
    if (!found) throw Error("The drive has no document or folder " + node);
    return found;
  };
  const folder = async (node) => {
    if (node === undefined || node === open()) return undefined;
    const found = await find(node);
    if (found.kind !== "folder") throw Error(found.name + " is not a folder");
    return found;
  };
  const permit = (what) => {
    if (!getUserPermissions().isAllowedToCreateDocuments)
      throw Error("User is not allowed to " + what);
  };
  return {
    async create(documentType, name, parent) {
      whole("create documents");
      const target = await folder(parent);
      const added = await addDocument(open(), name, documentType, target?.id);
      // The drive gives another name if it has this one already.
      return JSON.stringify(nodeOf(await find(added.id)));
    },
    async addFolder(name, parent) {
      const target = await folder(parent);
      return JSON.stringify(nodeOf(await addFolder(open(), name, target?.id)));
    },
    async rename(node, name) {
      const found = await find(node);
      permit("rename documents");
      // The action of Connect names the document of a node first, and a folder
      // has none. It also does not tell when the drive refuses the name.
      if (full || found.kind === "folder") {
        markLocalDriveWrite(open());
        const renamed = full
          ? await full.write.drives.renameNode(open(), node, name)
          : await client.write.execute(open(), "main", [
              action({
                type: "UPDATE_NODE",
                scope: "global",
                input: { id: node, name },
              }),
            ]);
        await renamed.readable;
      } else await actions.onRenameNode(name, found);
      const renamed = await find(node);
      if (renamed.name === found.name && found.name !== name)
        throw Error("The drive did not rename " + found.name);
    },
    async moveTo(node, parent) {
      const target = await folder(parent);
      await actions.onMoveNode(await find(node), target);
      // A drive keeps a folder where it is instead of putting it into itself.
      const moved = await find(node);
      if ((moved.parentFolder ?? undefined) !== target?.id)
        throw Error(moved.name + " cannot move there");
    },
    async copy(node, parent) {
      whole("copy documents");
      const { id: source } = await find(node);
      const target = await folder(parent);
      // The action of Connect only logs a document that it could not copy.
      permit("copy documents");
      markLocalDriveWrite(open());
      const copied = await full.write.drives.copyNode(
        open(),
        source,
        target?.id,
      );
      await copied.readable;
      invalidateDriveNodes(open());
    },
    async delete(node) {
      whole("delete documents");
      await deleteNode(open(), (await find(node)).id);
    },
  };
}

/**
 * What the page knows now, as two texts, and the calls of the component.
 * `listed` has the nodes of the drive when the component asked for them.
 */
export function usePage(doc, send, readMode, listed) {
  const { id: documentId, branch } = doc.header;
  const { canUndo, canRedo, ...history } = useUndo(doc, send);
  const { isAllowedToEditDocuments } = useUserPermissions();
  const user = useUser();
  const { theme } = useTheme();
  const files = useAttachments();
  const client = useReactorClient();
  const module = useReactorClientModule();
  const [drive] = useSelectedDriveSafe();
  const folder = useSelectedFolder();
  const openNode = useOpenNode();
  const changes = useNodeCalls(drive, client, module?.client);
  const nodes = useMemo(
    () => JSON.stringify(listed?.map(nodeOf) ?? null),
    [listed],
  );
  const store = () => {
    if (!files) throw Error("This site has no store for attached files");
    return files;
  };
  const state = JSON.stringify({
    readOnly: !!readMode || !isAllowedToEditDocuments,
    canUndo: !!canUndo,
    canRedo: !!canRedo,
    attachments: !!files,
    // Only what a component can show. The credential stays in the page.
    user: user && {
      address: user.address,
      did: user.did,
      name: user.profile?.username || user.ens?.name,
      avatar: user.profile?.userImage || user.ens?.avatarUrl,
    },
    theme,
    drive: drive && {
      id: drive.header.id,
      name: drive.header.name || drive.state.global.name || "",
      folder: folder?.id,
    },
  });
  const calls = {
    ...changes,
    undo: () => inOrder(documentId, history.undo),
    redo: () => inOrder(documentId, history.redo),
    async allowed(json) {
      const { client: full } = module ?? {};
      if (!full) return "null";
      try {
        const { evaluations } = await full.evaluateActions(
          documentId,
          branch || "main",
          JSON.parse(json),
        );
        return JSON.stringify(evaluations.map((e) => e.decision === "allow"));
      } catch (error) {
        if (error?.name === "AuthEnforcementDisabledError") return "null";
        throw error;
      }
    },
    upload: async (fileName, file) =>
      (
        await store().upload({
          file,
          fileName,
          mimeType: file.type || "application/octet-stream",
          documentId,
        })
      ).ref,
    download: async (ref) =>
      (await store().downloadBlob({ documentId, ref })).blob,
    save: async (ref, fileName) =>
      store().saveAttachment({ documentId, ref }, { fileName }),
    read: async (id) => snapshot(await client.read.get(id)),
    open(id) {
      if (id === undefined) return openNode(undefined);
      const node = listed?.find((node) => node.id === id);
      if (listed && !node)
        throw Error("The drive has no document or folder " + id);
      openNode(node ?? id);
    },
  };
  return { state, nodes, calls };
}
