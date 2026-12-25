// What a package editor gets for `@powerhousedao/reactor-browser`. The app
// writes the file of a document from its store. The page would first read the
// whole history, and it cannot save a file.
export * from "@powerhousedao/reactor-browser";
import { ask } from "./host.mjs";

export function downloadDocument(document) {
  if (document) ask({ download: document.header.id });
}
export function useDownloadDocument(id) {
  return async () => {
    if (id) ask({ download: id });
  };
}
