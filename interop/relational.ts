// A package using standard TypeScript processor and subgraph contracts. The
// two exports run in separate workers and share a PostgreSQL read model.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import {
  deletedDocumentId,
  type ProcessorRecord,
} from "@powerhousedao/shared/processors";
import { Subgraph, type SchemaBuilder } from "@powerhousedao/reactor-api";
import { ph, type PHDocumentHeader } from "document-model";

type Tables = { goals: { id: string; goal: string } };
const namespace = "planning/goals";
export class Goals extends Subgraph {
  static override readonly subgraphName = "goals";
  override async onSetup() {
    const model = await this.readClient.getDocumentModelModule("lab/sprint");
    if (model.version !== 1) throw new Error("expected sprint v1");
    const db = await this.relationalDb.createNamespace<Tables>(namespace);
    await db.schema
      .createTable("goals")
      .ifNotExists()
      .addColumn("id", "text", (c) => c.primaryKey())
      .addColumn("goal", "text", (c) => c.notNull())
      .execute();
  }
  static override getSchema(schema: SchemaBuilder<Goals>) {
    return [
      schema.query("projectedGoal", {
        args: { id: ph.String({ required: true }) },
        type: ph.String({ required: true }),
        resolve: async ({ request, subgraph, args }) => {
          await request.clients.read.get(args.id);
          const db = subgraph.relationalDb.queryNamespace<Tables>(namespace);
          const result = await db
            .selectFrom("goals")
            .select("goal")
            .where("id", "=", args.id)
            .executeTakeFirst();
          return result?.goal ?? "";
        },
      }),
    ];
  }
}
export async function processorFactory(host: IReactorProcessorHostModuleBase) {
  const db = await host.relationalDb.createNamespace<Tables>(namespace);
  return async (_drive: PHDocumentHeader): Promise<ProcessorRecord[]> => [
    {
      id: "goals",
      replayState: "collapse",
      filter: { documentType: ["lab/sprint"], scope: ["global", "document"] },
      processor: {
        async onDisconnect() {},
        async onOperations(rows) {
          for (const { operation, context } of rows) {
            const removed = deletedDocumentId({ operation, context });
            if (removed) {
              await db.deleteFrom("goals").where("id", "=", removed).execute();
              continue;
            }
            if (operation.action.scope !== "global") continue;
            const { goal } = JSON.parse(context.resultingState!).global;
            await db
              .insertInto("goals")
              .values({ id: context.documentId, goal })
              .onConflict((c) => c.column("id").doUpdateSet({ goal }))
              .execute();
          }
        },
      },
    },
  ];
}
