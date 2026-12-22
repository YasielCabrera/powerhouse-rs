// A rebuildable per-drive read model. An operation may be redelivered
// after shutdown, so update by document key instead of adding a delta.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import {
  hashNamespace,
  type ProcessorRecord,
} from "@powerhousedao/shared/processors";
import type { PHDocumentHeader } from "document-model";

const namespace = "field-notes/tasks";
export const summaryQuery = `SELECT total,done FROM ${hashNamespace(namespace)}.summaries WHERE document_id=$1 ORDER BY drive_id`;
type Schema = {
  summaries: {
    drive_id: string;
    document_id: string;
    total: number;
    done: number;
  };
};

export async function processorFactory(host: IReactorProcessorHostModuleBase) {
  const db = await host.relationalDb.createNamespace<Schema>(namespace);
  await db.schema
    .createTable("summaries")
    .ifNotExists()
    .addColumn("drive_id", "text", (c) => c.notNull())
    .addColumn("document_id", "text", (c) => c.notNull())
    .addColumn("total", "integer", (c) => c.notNull())
    .addColumn("done", "integer", (c) => c.notNull())
    .addPrimaryKeyConstraint("summary_key", ["drive_id", "document_id"])
    .execute();
  return async (drive: PHDocumentHeader): Promise<ProcessorRecord[]> => {
    const processor: ProcessorRecord["processor"] & {
      onPurge(id: string): Promise<void>;
    } = {
      async onDisconnect() {},
      async clear() {
        await db
          .deleteFrom("summaries")
          .where("drive_id", "=", drive.id)
          .execute();
      },
      async onPurge(id) {
        await db
          .deleteFrom("summaries")
          .where((eb) =>
            eb.or([eb("document_id", "=", id), eb("drive_id", "=", id)]),
          )
          .execute();
      },
      async onOperations(operations) {
        for (const { context, operation } of operations) {
          const id = context.documentId;
          if (operation.action.type === "DELETE_DOCUMENT") {
            await db
              .deleteFrom("summaries")
              .where("document_id", "=", id)
              .execute();
            continue;
          }
          if (!context.resultingState) continue;
          const tasks: { done: boolean }[] | undefined = JSON.parse(
            context.resultingState,
          ).global?.tasks;
          if (!tasks) continue;
          const counts = {
            total: tasks.length,
            done: tasks.filter((t) => t.done).length,
          };
          await db
            .insertInto("summaries")
            .values({ drive_id: drive.id, document_id: id, ...counts })
            .onConflict((c) =>
              c.columns(["drive_id", "document_id"]).doUpdateSet(counts),
            )
            .execute();
        }
      },
    };
    return [
      {
        id: "summaries",
        filter: { documentType: ["lab/sprint"], branch: ["main"] },
        replayState: "latest",
        processor,
      },
    ];
  };
}
