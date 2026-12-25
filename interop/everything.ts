// A package whose processors write down each operation that they receive. Without
// an output it has one processor per drive, which does nothing.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import type { ProcessorRecord } from "@powerhousedao/shared/processors";
import type { PHDocumentHeader } from "document-model";
import { appendFileSync } from "node:fs";

export function processorFactory(host: IReactorProcessorHostModuleBase) {
  const output = host.config?.get("output");
  if (!output)
    return (): ProcessorRecord[] => [
      {
        filter: {},
        processor: {
          onOperations: () => Promise.resolve(),
          onDisconnect: () => Promise.resolve(),
        },
      },
    ];
  const path = String(output);
  const write = (row: object) =>
    appendFileSync(path, JSON.stringify(row) + "\n");
  return (drive: PHDocumentHeader): ProcessorRecord[] => {
    const record = (
      processor: string,
      filter: ProcessorRecord["filter"],
      startFrom: ProcessorRecord["startFrom"] = "beginning",
    ): ProcessorRecord => ({
      filter,
      startFrom,
      processor: {
        onOperations(operations) {
          for (const { operation, context } of operations)
            write({
              drive: drive.id,
              processor,
              document: context.documentId,
              scope: context.scope,
              index: operation.index,
              type: operation.action.type,
            });
          return Promise.resolve();
        },
        onDisconnect() {
          write({ drive: drive.id, processor, type: "closed" });
          return Promise.resolve();
        },
      },
    });
    return [
      record("all", {}),
      record("sprints", { documentType: ["lab/sprint"], scope: ["document"] }),
      record("from now", {}, "current"),
    ];
  };
}
