// Standard factory contract as consumed by a TypeScript Switchboard.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import type { ProcessorRecord } from "@powerhousedao/shared/processors";
import type { PHDocumentHeader } from "document-model";
import { appendFile } from "node:fs/promises";
import { Sprint } from "./sprint.ts";
export async function processorFactory(host: IReactorProcessorHostModuleBase) {
  if (host.processorApp !== "switchboard" || !host.host?.key)
    throw new Error("missing host metadata");
  const path = String(host.config?.get("output"));
  const emit = (record: object) =>
    appendFile(path, JSON.stringify(record) + "\n");
  return async function (drive: PHDocumentHeader): Promise<ProcessorRecord[]> {
    await emit({ drive: drive.id, event: "open" });
    const records: ProcessorRecord[] = [];
    for (const mode of [
      "exact",
      "operations",
      "collapse",
      "latest",
      "current",
    ] as const) {
      records.push({
        id: mode,
        filter: {
          documentId: ["*"],
          branch: ["main"],
          scope: ["global"],
          documentType: ["lab/sprint"],
        },
        replayState: mode === "current" ? "latest" : mode,
        startFrom: mode === "current" ? "current" : "beginning",
        processor: {
          clearScope: "log",
          async clear() {
            await emit({ event: "clear", drive: drive.id });
          },
          async onDisconnect() {
            await emit({ event: "close", drive: drive.id, mode });
          },
          async onOperations(operations) {
            for (const { operation, context } of operations) {
              const state = context.resultingState
                ? JSON.parse(context.resultingState)
                : undefined;
              const current = await host.read.get(context.documentId);
              if (
                current.header.id !== context.documentId ||
                (state && state.header.id !== context.documentId)
              )
                throw new Error("state context mismatched");
              await emit({
                drive: drive.id,
                event: operation.action.type,
                mode,
                ordinal: context.ordinal,
                goal: state?.global?.goal,
              });
              if (
                mode === "current" &&
                operation.action.type === "SET_GOAL" &&
                state?.global?.goal === "mirror"
              ) {
                const h = await host.dispatch.execute(
                  context.documentId,
                  "main",
                  [
                    Sprint.actions.addTask({
                      id: "mirror",
                      title: "Follow up",
                    }),
                  ],
                );
                const { status } = await host.read.waitForJob(h.id);
                if (status !== "READ_READY") throw new Error("dispatch failed");
              }
            }
          },
        },
      });
    }
    return records;
  };
}
