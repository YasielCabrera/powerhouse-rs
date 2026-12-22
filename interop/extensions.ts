// A package written against the same public APIs as a TypeScript Switchboard.
import { Subgraph, type SchemaBuilder } from "@powerhousedao/reactor-api";
import { ph, reduceOne, stateReducerOf } from "document-model";
import { Sprint } from "./sprint.ts";

export class Planning extends Subgraph {
  static override readonly subgraphName = "planning";
  ready = false;
  override async onSetup() {
    this.ready = true;
  }
  static override getSchema(schema: SchemaBuilder<Planning>) {
    return [
      schema.query("planningModelProbe", {
        type: ph.Boolean({ required: true }),
        resolve: async ({ request }) => {
          const read = request.clients.read;
          const drive = await read.getDocumentModelModule(
            "powerhouse/reactor-drive",
          );
          const draft = await read.newDocument("powerhouse/reactor-drive");
          const byVersion = await read.getDocumentModelModuleForDocument(draft);
          if (drive.version !== byVersion.version)
            throw new Error("version mismatch");
          const step = (m: any, doc: any, action: any) =>
            reduceOne(
              doc,
              {
                id: action.id,
                timestampUtcMs: action.timestampUtcMs,
                action,
                index: 0,
                skip: 0,
                hash: "",
              },
              () => stateReducerOf(m.reducer)!,
            );
          const name = "📝".repeat(50000);
          const next = step(drive, draft, drive.actions.setDriveName({ name }));
          if (
            (next.state as unknown as { global: { name: string } }).global
              .name !== name
          )
            throw new Error("Rust model mismatch");
          let page = await read.getDocumentModelModules("lab/", {
            cursor: "",
            limit: 1,
          });
          const models = [...page.results];
          while (page.next) {
            page = await page.next();
            models.push(...page.results);
          }
          const sprint = models.find(
            (m) => m.documentModel.global.id === "lab/sprint",
          )!;
          const task = sprint.actions.addTask({ id: "one", title: "Plan" });
          const state = step(sprint, sprint.utils.createDocument(), task);
          try {
            step(sprint, state, task);
          } catch (error) {
            if (
              (error as { errorCode?: string }).errorCode === "DUPLICATE_TASK"
            )
              return true;
            throw error;
          }
          throw new Error("expected a typed reducer rejection");
        },
      }),
      schema.query("planningCount", {
        type: ph.Int({ required: true }),
        resolve: async ({ request, subgraph }) => {
          if (!subgraph.ready) throw new Error("not initialized");
          let page = await request.clients.read.find(
            { type: "lab/sprint" },
            undefined,
            { limit: 1, cursor: "" },
          );
          let count = page.results.length;
          while (page.next) {
            page = await page.next();
            count += page.results.length;
          }
          return count;
        },
      }),
      schema.query("planningReadOnly", {
        type: ph.Boolean({ required: true }),
        resolve: ({ request }) => {
          try {
            void request.clients.write;
            return false;
          } catch {
            return true;
          }
        },
      }),
      schema.mutation("planningClientProbe", {
        type: ph.String({ required: true }),
        resolve: async ({ request }) => {
          const { read, write } = request.clients;
          const check = (ok: unknown, detail: string) => {
            if (!ok) throw new Error(detail);
          };
          const type = "lab/sprint";
          check(
            (await read.getCreateSignaturePolicy()) === "v2-required",
            "signature policy",
          );
          check(
            (await read.getCreateProtocolVersions({ documentType: type }))[
              "base-reducer"
            ] === 3,
            "missing protocol",
          );
          const drive = await write.drives.create({
            global: { name: "Product" },
            slug: "product",
          });
          const id = drive.documentId;
          const folder = await write.drives.addFolder(id, "Design");
          const draft = await read.newDocument(type, { name: "Mobile" });
          draft.header.slug = "mobile";
          check(
            !(await write.isDocumentIdTaken(draft.header.id)),
            "draft already written",
          );
          const file = await write.drives.addFile(id, draft, folder.nodeId);
          const key = file.documentId;
          const receipt = await file.readable;
          check(
            key === draft.header.id &&
              receipt.job.result?.allApplied &&
              new Set(receipt.token.coordinates.map((c) => c.documentId))
                .size === 2,
            "invalid composite receipt",
          );
          check(
            (await write.describe("mobile")).documentId === key &&
              (await write.isDocumentIdTaken(key)),
            "id resolution",
          );
          check(
            (await read.drives.getNode(id, key)).parentFolder === folder.nodeId,
            "node parent",
          );
          check(
            (await read.drives.listNodes(id, null)).results.length === 1,
            "drive root",
          );
          const batch = await write.executeBatch({
            jobs: [
              {
                key: "first",
                documentId: key,
                scope: "global",
                branch: "main",
                actions: [Sprint.actions.setGoal({ goal: "Prototype" })],
                dependsOn: [],
              },
              {
                key: "second",
                documentId: key,
                scope: "global",
                branch: "main",
                actions: [Sprint.actions.setGoal({ goal: "Deliver" })],
                dependsOn: ["first"],
              },
            ],
          });
          check(
            (await batch.readable).second.job.result?.allApplied,
            "batch outcomes",
          );
          check(
            (await read.waitForJob(batch.jobs.first.id)).createdAtUtcIso,
            "job fields",
          );
          check((await write.undoRedoAvailability(key)).canUndo, "canUndo");
          check((await write.undoRedoTargets(key)).undoTarget, "targets");
          const goal = (d: any) => d.state.global.goal;
          check(
            goal(await (await write.undo(key)).document()) === "Prototype",
            "undo",
          );
          check(
            goal(await (await write.redo(key)).document()) === "Deliver",
            "redo",
          );
          check(
            (await read.getOperations(key, { scopes: ["global"] })).results
              .length >= 4,
            "history",
          );
          await write.drives.renameNode(id, key, "Tablet");
          await write.drives.moveNode(id, key, undefined);
          check(
            (await read.drives.getNode(id, key)).name === "Tablet",
            "file rename",
          );
          await write.drives.moveNode(id, key, folder.nodeId);
          await write.drives.copyNode(id, folder.nodeId, undefined);
          check(
            (await read.drives.listNodes(id)).results.length === 4,
            "copy subtree",
          );
          await write.drives.removeNode(id, folder.nodeId);
          check(
            (await read.drives.listNodes(id)).results.length === 2,
            "removed folders and files must leave the copied subtree",
          );
          check(
            (await read.isServed(key)) &&
              (await read.get(key).then(
                () => false,
                (error: Error) => /not.?found/i.test(error.message),
              )),
            "a deleted document is missing, but its history is served",
          );
          const parent = await write.createEmpty(type, { name: "First" });
          const other = await write.createEmpty(type, { name: "Second" });
          const child = await write.create(
            await read.newDocument(type, { name: "Child" }),
          );
          await write.addRelationship(
            parent.documentId,
            child.documentId,
            "depends",
            { active: false },
          );
          await write.updateRelationship(
            parent.documentId,
            child.documentId,
            "depends",
            { active: true },
          );
          const moved = await write.moveRelationship(
            parent.documentId,
            other.documentId,
            child.documentId,
            "depends",
          );
          check(
            (await moved.added.readable).job.result?.allApplied,
            "move failed",
          );
          const edges = await read.getIncomingRelationshipEdges(
            child.documentId,
            "depends",
          );
          check(
            edges.results[0]?.sourceId === other.documentId &&
              edges.results[0]?.metadata?.active,
            "edge metadata",
          );
          await write.removeRelationship(
            other.documentId,
            child.documentId,
            "depends",
          );
          await write.rename(child.documentId, "Revised");
          await write.setPreferredEditor(child.documentId, "test-editor");
          check(
            (await read.get(child.documentId)).header.name === "Revised",
            "header",
          );
          await write.deleteDocuments([
            child.documentId,
            other.documentId,
            parent.documentId,
          ]);
          return "passed";
        },
      }),
      schema.mutation("planningSetGoal", {
        args: {
          id: ph.String({ required: true }),
          goal: ph.String({ required: true }),
        },
        type: ph.String({ required: true }),
        resolve: async ({ request, args }) => {
          const handle = await request.clients.write.execute(args.id, "main", [
            Sprint.actions.setGoal({ goal: args.goal }),
          ]);
          await handle.readable;
          const doc = await handle.document();
          return (doc.state as unknown as { global: { goal: string } }).global
            .goal;
        },
      }),
      schema.subscription("planningSequence", {
        type: ph.Int({ required: true }),
        subscribe: async function* () {
          yield { planningSequence: 10 };
          yield { planningSequence: 20 };
        },
      }),
    ];
  }
}
export function countActions(
  delivery: { event?: unknown },
  state: { count?: number },
) {
  if (delivery.event) state.count = (state.count ?? 0) + 1;
  return state;
}
export function add(a: number, b: number) {
  return a + b;
}
export const environment = () => process.env.PH_PRIVATE_CREDENTIAL ?? "absent";
export function pending() {
  return new Promise(() => {});
}
