// Records every delivery, and fails while a switch file exists. The two
// processors differ only in their filter.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import {
  deletedDocumentId,
  type ProcessorRecord,
} from "@powerhousedao/shared/processors";
import type { PHDocumentHeader } from "document-model";
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { Sprint } from "./sprint.ts";

export async function processorFactory(host: IReactorProcessorHostModuleBase) {
  const path = String(host.config?.get("output"));
  const emit = (record: object) =>
    appendFileSync(path, JSON.stringify(record) + "\n");
  emit({ event: "host", ...host.host });
  return async function (drive: PHDocumentHeader): Promise<ProcessorRecord[]> {
    emit({ event: "open", drive: drive.id, name: drive.name });
    // A switch names the drive that it is for, or is empty for all.
    const fails = (name: string) => {
      const file = path + "." + name;
      if (!existsSync(file)) return false;
      return [drive.name, ""].includes(readFileSync(file, "utf8"));
    };
    if (existsSync(path + ".refuse") && drive.name !== "Two")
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
          emit({ event: "close", drive: drive.id, id });
        },
        async onOperations(operations) {
          emit({
            event: "batch",
            drive: drive.id,
            id,
            size: operations.length,
          });
          for (const { operation, context } of operations) {
            const { type, input } = operation.action;
            const goal = (input as { goal?: string }).goal;
            const removed = deletedDocumentId({ operation, context });
            if (goal === "poison" && fails("poison"))
              throw new Error("poisoned by " + id);
            if (removed && fails("keep"))
              throw new Error("could not erase " + removed);
            emit({
              event: type,
              drive: drive.id,
              id,
              document: context.documentId,
              ordinal: context.ordinal,
              goal,
              removed,
              state: context.resultingState !== undefined,
            });
            if (goal === "dispatch" || goal === "dispatch and wait") {
              const job = await host.dispatch.execute(
                context.documentId,
                "main",
                [Sprint.actions.setGoal({ goal: "dispatched" })],
              );
              emit({ event: "dispatched", id, status: job.status });
              if (goal === "dispatch") continue;
              const done = await host.read.waitForJob(job.id);
              emit({ event: "settled", id, status: done.status });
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
    if (existsSync(path + ".invalid") && drive.name !== "Two")
      return [{ ...record("content", []), id: 5 as unknown as string }];
    const records = [
      record("content", ["global"]),
      record("all", ["global", "document"]),
    ];
    return host.config?.get("single") ? records.slice(1) : records;
  };
}
