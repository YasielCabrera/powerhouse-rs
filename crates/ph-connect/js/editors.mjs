// React owns the editor container and Connect hooks. Yew owns its children.
// A draft stays mounted through model updates. Switching documents destroys
// the previous component and invalidates its writes.
import { createElement, useLayoutEffect, useRef, useState } from "react";
import { useSelectedDocumentOfType } from "@powerhousedao/reactor-browser";

function snapshot({ header, state }) {
  return JSON.stringify({ header, state });
}

export function rustEditors(entries, load) {
  return entries.map(({ id, name, documentType }) => {
    function RustEditor() {
      const [doc, send] = useSelectedDocumentOfType(documentType);
      const node = useRef(null),
        handle = useRef(null),
        latest = useRef(null);
      const [problem, fail] = useState("");
      const { id: key, branch } = doc.header;
      useLayoutEffect(() => {
        latest.current = { data: snapshot(doc), send };
        handle.current?.update(latest.current.data);
      }, [doc, send]);
      useLayoutEffect(() => {
        let active = true;
        fail("");
        const dispatch = (json) =>
          new Promise((resolve, reject) => {
            if (!active) throw Error("This document is no longer open");
            const actions = JSON.parse(json).map(({ type, scope, input }) => ({
              id: crypto.randomUUID(),
              timestampUtcMs: new Date().toISOString(),
              type,
              scope,
              input,
            }));
            const errors = (list) =>
              reject(Error(list.map((e) => e.message || String(e)).join(" ")));
            latest.current.send(actions, errors, (result, outcome) => {
              if (outcome?.rejected?.length) return errors(outcome.rejected);
              try {
                resolve(snapshot(result));
              } catch (error) {
                reject(error);
              }
            });
          });
        void load()
          .then((module) => {
            if (active)
              handle.current = module.mount(
                id,
                node.current,
                latest.current.data,
                dispatch,
              );
          })
          .catch((e) => {
            if (active) fail(String(e));
          });
        return () => {
          active = false;
          handle.current?.free();
          handle.current = null;
        };
      }, [key, branch]);
      if (problem) return createElement("p", { role: "alert" }, problem);
      return createElement("div", {
        ref: node,
        "data-ph-editor": id,
        style: { width: "100%", height: "100%", overflow: "auto" },
      });
    }
    return {
      config: { id, name },
      documentTypes: [documentType],
      Component: RustEditor,
    };
  });
}
