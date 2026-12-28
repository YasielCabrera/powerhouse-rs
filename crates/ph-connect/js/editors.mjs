// React owns the editor container and Connect hooks. Yew owns its children.
// A draft stays mounted through model updates. Switching documents destroys
// the previous component and invalidates its writes.
import {
  createElement,
  Fragment,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import {
  DRIVE_DOCUMENT_TYPES,
  useNodesInSelectedDrive,
  useSelectedDocumentOfType,
} from "@powerhousedao/reactor-browser";
import { action, snapshot, submit, usePage } from "./context.mjs";

const CALLS =
  "undo redo allowed upload download save read create addFolder rename moveTo copy delete".split(
    " ",
  );

// Reads the whole drive, so it runs only for a component that needs the list.
function Listing({ show }) {
  const nodes = useNodesInSelectedDrive();
  useLayoutEffect(() => show(nodes), [show, nodes]);
  return null;
}

export function rustEditors(entries, load) {
  return entries.map(({ id, name, documentType }) => {
    const app = DRIVE_DOCUMENT_TYPES.includes(documentType);
    // Connect gives a drive app its drive only as properties. The selected
    // document is the one that is open inside the app.
    const useTarget = app
      ? ({ document, dispatch }) => [document, dispatch]
      : () => useSelectedDocumentOfType(documentType);
    function RustEditor(props) {
      const [doc, send] = useTarget(props);
      const node = useRef(null),
        handle = useRef(null),
        latest = useRef(null);
      const [problem, fail] = useState("");
      const [listing, list] = useState(false);
      const [listed, show] = useState();
      const { id: key, branch } = doc.header;
      const data = useMemo(() => snapshot(doc), [doc]);
      const page = usePage(doc, send, props.context?.readMode, listed);
      useLayoutEffect(() => {
        latest.current = { data, send, page };
      });
      useLayoutEffect(() => {
        handle.current?.update(data);
      }, [data, page.state, page.nodes]);
      useLayoutEffect(() => {
        let active = true;
        fail("");
        const current = () => {
          if (!active) throw Error("This document is no longer open");
          return latest.current;
        };
        const dispatch = async (json) =>
          snapshot(await submit(current().send, JSON.parse(json).map(action)));
        const bridge = {
          state: () => latest.current.page.state,
          nodes: () => latest.current.page.nodes,
          list: () => list(true),
          open: (id) => current().page.calls.open(id),
        };
        for (const call of CALLS)
          bridge[call] = async (...args) => current().page.calls[call](...args);
        void load()
          .then((module) => {
            if (active)
              handle.current = module.mount(
                id,
                node.current,
                latest.current.data,
                dispatch,
                bridge,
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
      const { children } = props;
      if (problem)
        return createElement(
          Fragment,
          null,
          createElement("p", { role: "alert" }, problem),
          children,
        );
      const root = createElement("div", {
        ref: node,
        "data-ph-editor": id,
        style: {
          display: children ? "none" : undefined,
          width: "100%",
          height: "100%",
          overflow: "auto",
        },
      });
      // A drive app gets the open document as children. It takes the place of
      // the app, which stays mounted.
      return createElement(
        Fragment,
        null,
        listing && createElement(Listing, { show }),
        root,
        children,
      );
    }
    return {
      config: { id, name },
      documentTypes: app ? [...DRIVE_DOCUMENT_TYPES] : [documentType],
      Component: RustEditor,
    };
  });
}
