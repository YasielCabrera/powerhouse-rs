import { GenericDriveExplorer } from "@powerhousedao/powerhouse-vetra-packages/editors";
import { baseDocumentModels } from "../connect/models.mjs";
import { editors as applicationEditors } from "../../../../examples/field-notes/app.tsx";
import { withToolbar } from "./sample.tsx";

export { manifest } from "../../../../examples/field-notes/app.tsx";
export const documentModels = baseDocumentModels;
export const upgradeManifests = [];
export const editors = [
  GenericDriveExplorer,
  ...applicationEditors.map((editor) =>
    editor.documentTypes.includes("lab/sprint") ? withToolbar(editor) : editor,
  ),
];
