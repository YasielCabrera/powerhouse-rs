import { inspectDocumentModelDefinition } from "document-model";
import { Sprint } from "../../../../interop/sprint.ts";
import { loadRustModel } from "../../../ph-model-wasm/js/model.mjs";
import drive from "../../../../target/browser/reactor_drive_model.wasm";
import group from "../../../../target/browser/reactor_group_model.wasm";
import documentDrive from "../../../../target/browser/document_drive_model.wasm";
// SharedWorker must install its connect listener before yielding.
const platform = [
  loadRustModel(drive),
  loadRustModel(group),
  loadRustModel(documentDrive),
];
export const baseDocumentModels = [Sprint, ...platform];
export { Sprint };
for (const model of baseDocumentModels) {
  if (inspectDocumentModelDefinition(model).kind !== "structured")
    throw Error("Code-first models required");
}
