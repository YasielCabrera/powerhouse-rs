// Records every delivery, and fails while a switch file exists. The two
// processors differ only in their filter.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import {
  deletedDocumentId,
  type ProcessorRecord,
} from "@powerhousedao/shared/processors";
import type { PHDocumentHeader } from "document-model";
import { appendFile, readFile } from "node:fs/promises";
import { Sprint } from "./sprint.ts";

export async function processorFactory(host: IReactorProcessorHostModuleBase) {
  const path = String(host.config?.get("output"));
  const emit = (record: object) =>
    appendFile(path, JSON.stringify(record) + "\n");
  /** What the test wrote into a switch, or nothing without the file. */
  const read = (name: string) =>
    readFile(path + "." + name, "utf8").catch(() => undefined);
  await emit({ event: "host", ...host.host });
  return async function (drive: PHDocumentHeader): Promise<ProcessorRecord[]> {
    await emit({ event: "open", drive: drive.id, name: drive.name });
    // A switch names the drive that it is for, or is empty for all.
    const fails = async (name: string) => {
      const value = await read(name);
      return value !== undefined && [drive.name, ""].includes(value);
    };
    if ((await read("refuse")) !== undefined && drive.name !== "Two")
      throw new Error("no processors for this drive");
    const record = (
      id: string,
      scope: string[],
      documentType = ["lab/sprint", "lab/drive"],
    ): ProcessorRecord => ({
      id,
      filter: { documentType, branch: ["main"], scope },
      replayState: "exact",
      processor: {
        async onDisconnect() {
          await emit({ event: "close", drive: drive.id, id });
        },
        async onOperations(operations) {
          await emit({
            event: "batch",
            drive: drive.id,
            id,
            size: operations.length,
          });
          for (const { operation, context } of operations) {
            const { type, input } = operation.action;
            const goal = (input as { goal?: string }).goal;
            const removed = deletedDocumentId({ operation, context });
            if (goal === "poison" && (await fails("poison")))
              throw new Error("poisoned by " + id);
            if (removed && (await fails("keep")))
              throw new Error("could not erase " + removed);
            await emit({
              event: type,
              drive: drive.id,
              id,
              document: context.documentId,
              ordinal: context.ordinal,
              goal,
              removed,
              state: context.resultingState !== undefined,
              now:
                context.resultingState &&
                JSON.parse(context.resultingState).global?.goal,
            });
            if (goal === "dispatch" || goal === "dispatch and wait") {
              const job = await host.dispatch.execute(
                context.documentId,
                "main",
                [Sprint.actions.setGoal({ goal: "dispatched" })],
              );
              await emit({ event: "dispatched", id, status: job.status });
              if (goal === "dispatch") continue;
              const done = await host.read.waitForJob(job.id);
              await emit({ event: "settled", id, status: done.status });
            }
            if (drive.name === "Two") continue;
            // Finishes after the handler has already returned.
            if (goal === "unawaited") void host.read.get(context.documentId);
            if (goal?.startsWith("large "))
              await host.read.getOperations(context.documentId);
            if (goal?.startsWith("read model "))
              host.getReadModel(goal.slice("read model ".length));
            if (goal === "database")
              await host.relationalDb.createNamespace("example");
          }
        },
      },
    });
    if ((await read("invalid")) !== undefined && drive.name !== "Two")
      return [{ ...record("content", []), id: 5 as unknown as string }];
    const records = [
      record("content", ["global"]),
      record("all", ["global", "document"]),
    ];
    return host.config?.get("single") ? records.slice(1) : records;
  };
}
