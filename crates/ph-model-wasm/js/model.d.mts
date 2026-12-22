import type {
  MaterializedDocumentModelModule,
  UpgradeManifest,
} from "document-model";

export function loadRustModels(bytes: BufferSource): {
  documentModels: MaterializedDocumentModelModule[];
  upgradeManifests: UpgradeManifest<readonly number[]>[];
};
export function loadRustModel(
  bytes: BufferSource,
): MaterializedDocumentModelModule;
