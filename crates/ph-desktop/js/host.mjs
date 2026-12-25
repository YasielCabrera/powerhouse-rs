// The parts of Connect around an editor that the native app has instead. The
// document toolbar of the design system reaches them through the store.
import { setPHModal, subscribePHStore } from "@powerhousedao/reactor-browser";

/** Stands for the address of the Switchboard, which the page does not get. */
export const SWITCHBOARD = "https://switchboard.invalid/graphql/r";

/** Send one request to the app. */
export function ask(request) {
  window.ipc.postMessage(JSON.stringify({ type: "host", request }));
}
export function hostOf() {
  const empty = {};
  const noSearch = () => {};
  const open = window.open.bind(window);
  window.open = (url, ...rest) => {
    if (!String(url).startsWith(new URL(SWITCHBOARD).origin))
      return open(url, ...rest);
    ask("switchboard");
    return null;
  };
  let left = noSearch;
  return {
    /** A message of an editor. The app shows only its text. */
    toast(content, { type } = {}) {
      if (typeof content !== "string" || !content) return;
      ask({ toast: { text: content.slice(0, 500), error: type === "error" } });
    },
    /** Do the dialogs of the toolbar in the app. */
    follow(store) {
      left();
      left = subscribePHStore(
        store,
        () => {
          const { modal } = store;
          if (!modal) return;
          setPHModal(undefined);
          if (modal.type === "confirmDocumentUpgrade") ask("upgrade");
        },
        "modal",
      );
    },
    navigation(drive, document) {
      return {
        location: () => ({ pathname: `/d/${drive}/${document}`, search: "" }),
        open(target) {
          // The app shows one document. All other places are outside of it.
          if (!target?.nodeSlug?.endsWith(document)) ask("close");
        },
        closeOpened() {
          ask("close");
          return true;
        },
        setSearch(update) {
          if ("history" in update(empty)) ask("history");
        },
        useSearchParams: () => empty,
        useSetSearchParams: () => noSearch,
      };
    },
  };
}
