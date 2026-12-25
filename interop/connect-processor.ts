// A package written against the public TypeScript interfaces. The same
// processor is mounted twice, with separate dispatch capabilities.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import type { ProcessorRecord } from "@powerhousedao/shared/processors";
import {
  deletedDocumentId,
  hashNamespace,
} from "@powerhousedao/shared/processors";
import type { PHDocumentHeader } from "document-model";
import { Sprint } from "./sprint.ts";
import { AnalyticsPath } from "@powerhousedao/analytics-engine-core";
import { DateTime } from "luxon";

type Tables = {
  updates: {
    key: string;
    source: string;
    drive: string;
    item: string;
    goal: string;
    position: number;
  };
};
export const projectionQuery =
  "SELECT goal,drive,item,source FROM " +
  hashNamespace("example") +
  ".updates ORDER BY position,source";
export async function processorFactory(host: IReactorProcessorHostModuleBase) {
  if (host.processorApp !== "connect" || !host.host?.key)
    throw Error("Missing Connect context");
  const source = String(host.config?.get("source"));
  const analytics = host.analyticsStore;
  const location = AnalyticsPath.fromString("metrics/followups");
  async function verifyMetric() {
    const records = await analytics.getMatchingSeries({
      metrics: ["Count"],
      start: null,
      end: null,
      select: { team: [AnalyticsPath.fromString("studio")] },
    });
    const first = records[0];
    if (
      records.length !== 1 ||
      first.source.toString() !== location.toString() ||
      first.value !== 1 ||
      first.start.toISODate() !== "2026-03-01" ||
      typeof first.dimensions.team === "string" ||
      first.dimensions.team.label !== "Field team"
    )
      throw Error("Missing processor metric");
  }
  const db = await host.relationalDb.createNamespace<Tables>("example");
  await db.schema
    .createTable("updates")
    .ifNotExists()
    .addColumn("key", "text", (c) => c.primaryKey())
    .addColumn("source", "text")
    .addColumn("drive", "text")
    .addColumn("item", "text")
    .addColumn("goal", "text")
    .addColumn("position", "integer")
    .execute();
  return async (drive: PHDocumentHeader): Promise<ProcessorRecord[]> => [
    {
      id: source,
      replayState: "exact",
      filter: {
        scope: ["global", "document"],
        branch: ["main"],
        documentType: ["lab/sprint"],
      },
      processor: {
        async onDisconnect() {
          await db
            .insertInto("updates")
            .values({
              key: source + "/close",
              source,
              drive: drive.id,
              item: "close",
              goal: "close",
              position: 0,
            })
            .onConflict((c) => c.column("key").doNothing())
            .execute();
        },
        async clear() {
          await db.deleteFrom("updates").where("source", "=", source).execute();
        },
        async onOperations(rows) {
          for (const { context, operation } of rows) {
            const removed = deletedDocumentId({ context, operation });
            if (removed)
              await db
                .deleteFrom("updates")
                .where("item", "=", removed)
                .where("source", "=", source)
                .execute();
            if (operation.action.type !== "SET_GOAL") continue;
            const { goal } = JSON.parse(context.resultingState!).global;
            const current = await host.read.get(context.documentId);
            if (current.header.id !== context.documentId)
              throw Error("Wrong read context");
            if (goal === "mirror") {
              const id = source + "-followup";
              const existing = (
                current.state as unknown as {
                  global: { tasks: { id: string }[] };
                }
              ).global.tasks.some((t) => t.id === id);
              if (!existing) {
                try {
                  const result = await host.dispatch.execute(
                    context.documentId,
                    "main",
                    [
                      Sprint.actions.addTask({
                        id,
                        title: "Inspect " + source,
                      }),
                    ],
                  );
                  const { status } = await host.read.waitForJob(result.id);
                  if (status !== "READ_READY" || source !== "writer")
                    throw Error("Wrong dispatch result");
                } catch (error) {
                  if (
                    source !== "reader" ||
                    !String(error).includes("ProcessorDispatchDenied")
                  )
                    throw error;
                }
              }
            }
            if (goal === "mirror") {
              // The document is the only one, in the only folder.
              const names = async (folder?: string | null) => {
                const { drives } = host.read;
                const { results } = await drives.listNodes(drive.id, folder);
                return results.map((node) => node.id).toSorted();
              };
              const [folder, ...others] = await names(null);
              const nodes = [folder, context.documentId].toSorted();
              if (
                others.length ||
                String(await names()) !== String(nodes) ||
                String(await names(folder)) !== context.documentId
              )
                throw Error("Wrong nodes in the drive");
            }
            if (source === "writer" && goal === "mirror") {
              await analytics.clearSeriesBySource(location);
              let notified = false;
              const stop = analytics.subscribeToSource(
                AnalyticsPath.fromString("metrics"),
                () => {
                  notified = true;
                },
              );
              await analytics.addSeriesValue({
                source: location,
                metric: "Count",
                value: 1,
                start: DateTime.utc(2026, 3, 1),
                dimensions: { team: AnalyticsPath.fromString("studio/field") },
                dimensionMetadata: {
                  path: "studio/field",
                  label: "Field team",
                },
              });
              stop();
              if (!notified) throw Error("Missing series update");
              await verifyMetric();
            }
            if (goal === "after restart") await verifyMetric();
            await db
              .insertInto("updates")
              .values({
                key: source + "/" + operation.id,
                source,
                drive: drive.id,
                item: context.documentId,
                goal,
                position: context.ordinal,
              })
              .onConflict((c) => c.column("key").doNothing())
              .execute();
          }
        },
      },
    },
  ];
}
