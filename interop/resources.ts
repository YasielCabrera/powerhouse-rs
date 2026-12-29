import { Subgraph, type SchemaBuilder } from "@powerhousedao/reactor-api";
import { AnalyticsPath } from "@powerhousedao/analytics-engine-core";
import { DateTime } from "luxon";
import { ph } from "document-model";
type Services = ConstructorParameters<typeof Subgraph>[0];
const path = AnalyticsPath.fromString;
export class Resources extends Subgraph {
  static override readonly subgraphName = "resources";
  readonly store: Services["analyticsStore"];
  constructor(args: Services) {
    super(args);
    this.store = args.analyticsStore;
  }
  static override getSchema(s: SchemaBuilder<Resources>) {
    return [
      s.mutation("noteMetric", {
        type: ph.Int({ required: true }),
        resolve: async ({ subgraph }) => {
          const store = subgraph.store;
          const source = path("studio/release");
          await store.clearSeriesBySource(source);
          let updated = false;
          const unsubscribe = store.subscribeToSource(source, () => {
            updated = true;
          });
          await store.addSeriesValue({
            source,
            start: DateTime.utc(2026, 3, 1),
            value: 17,
            metric: "Count",
            dimensions: { team: path("studio/field") },
            dimensionMetadata: { path: "studio/field", label: "Field team" },
          });
          unsubscribe();
          if (!updated) throw new Error("subscriber was not notified");
          return (await store.getDimensions()).filter(
            (d: { name: string }) => d.name === "team",
          ).length;
        },
      }),
      s.query("showMetric", {
        type: ph.String({ required: true }),
        resolve: async ({ subgraph }) => {
          const series = await subgraph.store.getMatchingSeries({
            metrics: ["Count"],
            start: null,
            end: null,
            select: { team: [path("studio")] },
          });
          const result = series[0]!;
          return [
            result.source.toString(),
            result.start.toISODate(),
            result.value,
            (result.dimensions.team as any).label,
          ].join(" ");
        },
      }),
      s.mutation("attachReport", {
        type: ph.String({ required: true }),
        resolve: async ({ subgraph, request }) => {
          const attachments = subgraph.attachmentsFor(request);
          const bytes = new Uint8Array(1_200_003).map((_, i) => i % 251);
          const file = new Blob([bytes], { type: "application/octet-stream" });
          const uploaded = await attachments.upload({
            file,
            fileName: "study.bin",
          });
          const again = await attachments.upload({
            file,
            fileName: "study.bin",
          });
          if (again.ref !== uploaded.ref)
            throw new Error("deduplication mismatch");
          const w = request.clients.write;
          const doc = await w.createEmpty("lab/files", { name: "Research" });
          let blocked = false;
          try {
            await attachments.downloadBlob({
              documentId: doc.documentId,
              ref: uploaded.ref,
            });
          } catch {
            blocked = true;
          }
          if (!blocked) throw new Error("unreferenced file disclosed");
          const module =
            await request.clients.read.getDocumentModelModule("lab/files");
          const handle = await w.execute(doc.documentId, "main", [
            module.actions.addFile({ name: "Study", attachment: uploaded.ref }),
          ]);
          await handle.readable;
          const input = { documentId: doc.documentId, ref: uploaded.ref };
          const result = await attachments.downloadBlob(input);
          const actual = new Uint8Array(await result.blob.arrayBuffer());
          if (
            bytes.length !== actual.length ||
            bytes.some((v, i) => v !== actual[i])
          )
            throw new Error("file content mismatch");
          const link = await attachments.getShareLink({
            ...input,
            expiresIn: 20,
          });
          if (!new URL(link.url).searchParams.get("signature"))
            throw new Error("no signed URL");
          return uploaded.ref;
        },
      }),
      s.mutation("attachMany", {
        type: ph.Int({ required: true }),
        resolve: async ({ subgraph, request }) => {
          const attachments = subgraph.attachmentsFor(request);
          // More than one account can have open at a time, and each one larger
          // than what the server takes before the upload begins.
          const uploads = Array.from({ length: 9 }, (_, n) =>
            attachments.upload({
              file: new Blob([new Uint8Array(1_200_000).fill(n)], {
                type: "application/octet-stream",
              }),
              fileName: `part-${n}.bin`,
            }),
          );
          return new Set((await Promise.all(uploads)).map((u) => u.ref)).size;
        },
      }),
      s.mutation("abortReport", {
        type: ph.String({ required: true }),
        resolve: async ({ request, subgraph }) => {
          const api = subgraph.attachmentsFor(request);
          const preprocessed = await api.preprocess(
            new Blob([new Uint8Array(600000)], {
              type: "application/octet-stream",
            }),
            { fileName: "cancel.bin" },
          );
          const abort = new AbortController();
          try {
            await api.reserve(preprocessed.options, (h) =>
              h.send(preprocessed.blob, {
                signal: abort.signal,
                onProgress: () => abort.abort(),
              }),
            );
          } catch (err) {
            if ((err as Error).name === "AbortError")
              return preprocessed.options.clientHash;
            throw err;
          }
          throw new Error("cancelled upload was committed");
        },
      }),
    ];
  }
}
