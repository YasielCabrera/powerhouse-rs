// A read model with tables of its own for each drive, as the project generator
// of TypeScript writes it. An editor reads it with `useRelationalQuery`.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import {
  RelationalDbProcessor,
  type ProcessorFilter,
  type ProcessorRecord,
} from "@powerhousedao/shared/processors";
import type { OperationWithContext, PHDocumentHeader } from "document-model";

type Schema = { goals: { document_id: string; goal: string } };

const filter: ProcessorFilter = {
  branch: ["main"],
  documentType: ["lab/sprint"],
  scope: ["global"],
};
type Read = IReactorProcessorHostModuleBase["read"];
export class SprintGoals extends RelationalDbProcessor<Schema> {
  read?: Read;
  // A bundler can change the name of the class.
  static override getNamespace(driveId: string) {
    return "SprintGoals_" + driveId;
  }
  async initAndUpgrade() {
    await this.relationalDb.schema
      .createTable("goals")
      .ifNotExists()
      .addColumn("document_id", "text", (c) => c.primaryKey())
      .addColumn("goal", "text", (c) => c.notNull())
      .execute();
  }
  // The processor of each drive gets the documents of all drives.
  async isHere(documentId: string) {
    const edges = await this.read?.getIncomingRelationshipEdges(documentId);
    return edges?.results.some((edge) => edge.sourceId === this._driveId);
  }
  async onOperations(operations: OperationWithContext[]) {
    for (const { context } of operations) {
      if (!context.resultingState) continue;
      if (!(await this.isHere(context.documentId))) continue;
      const { goal } = JSON.parse(context.resultingState).global;
      await this.relationalDb
        .insertInto("goals")
        .values({ document_id: context.documentId, goal })
        .onConflict((c) => c.column("document_id").doUpdateSet({ goal }))
        .execute();
    }
  }
  async onDisconnect() {}
}
export const goalsFactory =
  (host: IReactorProcessorHostModuleBase) =>
  async (drive: PHDocumentHeader): Promise<ProcessorRecord[]> => {
    const namespace = SprintGoals.getNamespace(drive.id);
    const db = await host.relationalDb.createNamespace<Schema>(namespace);
    const processor = new SprintGoals(namespace, filter, db, drive.id);
    processor.read = host.read;
    await processor.initAndUpgrade();
    return [{ processor, filter }];
  };
