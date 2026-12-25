import { createElement as h } from "react";
import { createRoot } from "react-dom/client";
import {
  bindPHStoreToWindow,
  createDispatch,
  DriveProvider,
  EditorDocumentProvider,
  PHStoreProvider,
} from "@powerhousedao/reactor-browser";
import { snapshotStore } from "./client.mjs";
import { hostOf } from "./host.mjs";
import { files } from "./attachments.mjs";

// The page receives values, never a filesystem, key, shell or network API.
export function mount(source, selected, { editorId, documentTypes } = {}) {
  const post = (value) => window.ipc.postMessage(JSON.stringify(value));
  const value = selected.split(".").reduce((o, k) => o?.[k], source);
  const candidates = editorId
    ? [value].flat().filter((item) => item?.config?.id === editorId)
    : [value];
  if (
    editorId &&
    (candidates.length !== 1 ||
      !candidates[0]?.Component ||
      documentTypes.some((t) => !candidates[0].documentTypes?.includes(t)))
  )
    throw new Error("Missing or inconsistent editor declaration " + editorId);
  const editor = candidates[0];
  if (!editor) throw new Error("Missing editor export " + selected);
  const Component = editor.Component ?? editor;
  const pending = new Map();
  let next = 0;
  function send(type, body) {
    return new Promise((resolve, reject) => {
      if (pending.size >= 64)
        throw new Error("Too many active editor requests");
      const id = ++next;
      const message = { type, id, ...body };
      if (
        new TextEncoder().encode(JSON.stringify(message)).length >
        1024 * 1024
      )
        throw new RangeError("Message exceeds 1 MiB");
      const timer = setTimeout(
        () => {
          pending.delete(id);
          reject(
            new Error(
              "Editor request timed out. Check the document before retrying a write.",
            ),
          );
        },
        body?.query?.operation === "save" ? 300000 : 30000,
      );
      pending.set(id, { resolve, reject, timer });
      try {
        post(message);
      } catch (error) {
        clearTimeout(timer);
        pending.delete(id);
        reject(error);
      }
    });
  }
  function reply(id, result) {
    const call = pending.get(id);
    if (!call) return;
    clearTimeout(call.timer);
    pending.delete(id);
    if (result.error) call.reject(new Error(result.error));
    else call.resolve(result);
  }
  const fail = (error) =>
    post({ type: "error", message: String(error?.message ?? error) });
  const root = createRoot(document.getElementById("root"), {
    onUncaughtError: fail,
  });
  const host = hostOf();
  let current, store;
  const dispatch = createDispatch(() => current?.document);
  const driveDispatch = createDispatch(() => current?.drive);
  const attachments = files(send);
  function render(packet) {
    try {
      const { document, drive } = packet;
      if (
        editor.documentTypes?.length &&
        !editor.documentTypes.includes(document.header.documentType)
      )
        throw new Error("Incompatible editor");
      const props = {
        document,
        dispatch,
        documentId: document.header.id,
        context: { readMode: false },
      };
      const previous = store;
      store = snapshotStore(
        packet,
        editor,
        send,
        host,
        packet.attachments ? attachments : undefined,
      );
      bindPHStoreToWindow(store);
      host.follow(store);
      current = packet;
      const child = h(
        EditorDocumentProvider,
        { document, dispatch },
        h(Component, props),
      );
      root.render(
        h(
          PHStoreProvider,
          { store },
          drive
            ? h(
                DriveProvider,
                {
                  value: {
                    drive,
                    dispatch: driveDispatch,
                    nodeId: document.header.id,
                    folder: store.selectedFolder,
                  },
                },
                child,
              )
            : child,
        ),
      );
      previous?.documentCache.dispose();
    } catch (error) {
      fail(error);
    }
  }
  window.powerhouse = { render, reply };
  post({ type: "ready" });
}
