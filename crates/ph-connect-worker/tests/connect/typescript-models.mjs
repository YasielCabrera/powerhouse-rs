// The TypeScript site of the tests has one model more than the Rust site.
import { loadRustModels } from "../../../ph-model-wasm/js/model.mjs";
import board from "../../../../target/browser/board.wasm";
import { baseDocumentModels as shared, Sprint } from "./models.mjs";
const extra = loadRustModels(board).documentModels.filter(
  (model) => model.documentModel.global.id === "lab/board",
);
export const baseDocumentModels = [...shared, ...extra];
export { Sprint };
