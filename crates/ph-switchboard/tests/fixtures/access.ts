// Subgraphs that protect their data with the helpers of `BaseSubgraph`.
import {
  BaseSubgraph,
  applyReadableFilter,
  defineIndexSubgraph,
  type Context,
  type ReadableFilter,
} from "@powerhousedao/reactor-api";
import type { IRelationalDb } from "@powerhousedao/shared/processors";
import { parse } from "graphql";
import { setTimeout as pause } from "node:timers/promises";

type Tables = { files: { document_id: string } };
const message = async (run: () => unknown) => {
  try {
    return JSON.stringify(await run());
  } catch (error) {
    return "error: " + (error as Error).message;
  }
};

export class Access extends BaseSubgraph {
  name = "access";
  setup = "";
  late = "";
  waiting: { ctx: Context; go: () => void }[] = [];
  typeDefs = parse(`
    type Query {
      read(id: String!): String!
      listed: Boolean!
      setup: String!
      together(id: String!): String!
      leave(id: String!): String!
      late: String!
      many(ids: [String!]!, times: Int!): String!
      permission(id: String!): String!
      owner(id: String!): String!
    }
    type Mutation { write(id: String!): String! share(id: String!, address: String!): String! }
    type Subscription {
      reads(id: String!): String!
      changes(id: String!): String!
    }
  `);
  resolvers = {
    Query: {
      read: async (_: unknown, { id }: { id: string }, ctx: Context) => {
        const handle = await this.assertCanRead(id, ctx);
        return (await ctx.clients.read.get(handle.fetchIdentifier)).header.name;
      },
      listed: (_: unknown, _args: unknown, ctx: Context) =>
        this.isListedAdmin(ctx),
      setup: () => this.setup,
      // Two callers wait for each other. Then each asks for itself and with
      // the context of the other one.
      together: async (_: unknown, { id }: { id: string }, ctx: Context) => {
        await new Promise<void>((go) => {
          this.waiting.push({ ctx, go });
          if (this.waiting.length === 2) this.waiting.forEach((w) => w.go());
        });
        const other = this.waiting.find((w) => w.ctx !== ctx)!.ctx;
        const service = this.authorizationService;
        const mine = ctx.user?.address;
        return JSON.stringify({
          address: mine ?? null,
          admin: service.isSupremeAdmin(mine),
          read: await this.canReadDocument(id as never, ctx),
          otherAdmin: await message(() =>
            service.isSupremeAdmin(other.user?.address),
          ),
          otherRead: await message(() =>
            this.canReadDocument(id as never, other),
          ),
        });
      },
      leave: (_: unknown, { id }: { id: string }, ctx: Context) => {
        void pause(50).then(async () => {
          this.late = JSON.stringify([
            await message(() => this.canReadDocument(id as never, ctx)),
            await message(() => this.readableFilter(ctx)),
            await message(() => this.isListedAdmin(ctx)),
          ]);
        });
        return "left";
      },
      late: () => this.late,
      many: async (
        _: unknown,
        { ids, times }: { ids: string[]; times: number },
        ctx: Context,
      ) => {
        const asked = Array.from({ length: times }, () => ids).flat();
        const together = await Promise.all(
          asked.map((id) => this.canReadDocument(id as never, ctx)),
        );
        const inTurn = await this.readableByHost(
          asked.map((id) => ({ id })),
          ctx,
        );
        const right = asked.every(
          (id, n) => together[n] === inTurn.some((item) => item.id === id),
        );
        return `${asked.length} ${inTurn.length} ${right}`;
      },
      permission: async (_: unknown, { id }: { id: string }, ctx: Context) =>
        String(
          await this.documentPermissionService!.getUserPermission(
            id,
            ctx.user!.address,
          ),
        ),
      owner: async (_: unknown, { id }: { id: string }) =>
        String(await this.documentPermissionService!.getDocumentOwner(id)),
    },
    Mutation: {
      write: async (_: unknown, { id }: { id: string }, ctx: Context) =>
        (await this.assertCanWrite(id, ctx)).fetchIdentifier,
      share: async (
        _: unknown,
        { id, address }: { id: string; address: string },
        ctx: Context,
      ) => {
        const entry = await this.documentPermissionService!.grantPermission(
          id,
          address,
          "READ",
          ctx.user!.address,
        );
        return entry.permission + entry.createdAt.getTime().toString().length;
      },
    },
    Subscription: {
      reads: {
        subscribe: async function* (
          this: void,
          _: unknown,
          { id }: { id: string },
          ctx: Context,
        ) {
          while (true) {
            const read = await self().canReadDocument(id as never, ctx);
            yield { reads: `${ctx.user?.address} ${read}` };
          }
        },
      },
      // Two callers follow the same document. Each event asks with the context
      // of its own caller, and with the context of the other one.
      changes: {
        subscribe: async function* (
          this: void,
          _: unknown,
          { id }: { id: string },
          ctx: Context,
        ) {
          followers.push(ctx);
          let events = 0;
          let wake = () => {};
          const clients = ctx.clients as any;
          const off = clients.read.subscribe({ ids: [id] }, () => {
            events++;
            wake();
          });
          const report = async () => {
            const other = followers.find((follower) => follower !== ctx);
            const read = (of?: Context) =>
              message(() => self().canReadDocument(id as never, of!));
            return {
              address: ctx.user?.address ?? null,
              tenant: ctx.headers["x-tenant"],
              name: await message(
                async () => (await clients.read.get(id)).header.name,
              ),
              filter: await message(() => self().readableFilter(ctx).kind),
              read: await read(ctx),
              otherRead: other ? await read(other) : null,
              events,
            };
          };
          try {
            yield { changes: JSON.stringify(await report()) };
            for (;;) {
              const seen = events;
              while (events === seen)
                await new Promise<void>((resolve) => (wake = resolve));
              yield { changes: JSON.stringify(await report()) };
            }
          } finally {
            off();
          }
        },
      },
    },
  };
  override async onSetup() {
    self = () => this;
    this.http.get("read/:id", { auth: "renown-optional" }, async (_, ctx) =>
      Response.json(
        await this.authorizationService.canRead(
          ctx.params.id as never,
          ctx.user?.address,
        ),
      ),
    );
    this.setup = JSON.stringify([
      this.authorizationService.config.policy,
      await message(() => this.authorizationService.isSupremeAdmin()),
      await message(() => this.authorizationService.canRead("x" as never)),
      await message(() => this.readableDocuments!.filterFor(undefined)),
    ]);
  }
}
let self: () => Access;
const followers: Context[] = [];

let db: IRelationalDb<Tables>;
let kept: ReadableFilter | undefined;
export class Files extends defineIndexSubgraph({
  name: "file-index",
  typeDefs: parse(`
    type Query { fileIndex: FileQueries! keep: String! reuse: [String!]! }
    type FileQueries { files(drive: String!): [String!]! }
    type Mutation { index(ids: [String!]!): Boolean! }
  `),
  index: (_drive, relationalDb) =>
    relationalDb.queryNamespace<Tables>("access/files"),
  access: {
    scope: { drive: "drive" },
    fields: {
      "FileQueries.files": { rows: "document", column: "document_id" },
    },
  },
  queries: {
    "FileQueries.files": async ({ db, restrict }) =>
      (
        await restrict(
          db.selectFrom("files").select("document_id").orderBy("document_id"),
        ).execute()
      ).map((row) => row.document_id),
  },
  resolvers: {
    Query: { fileIndex: () => ({}) },
    Mutation: {
      index: async (_: unknown, { ids }: { ids: string[] }) => {
        await db
          .insertInto("files")
          .values(ids.map((document_id) => ({ document_id })))
          .execute();
        return true;
      },
    },
  },
}) {
  override async onSetup() {
    db = await this.relationalDb.createNamespace<Tables>("access/files");
    await db.schema
      .createTable("files")
      .addColumn("document_id", "text")
      .execute();
    Object.assign(this.resolvers.Query, {
      keep: (_: unknown, _args: unknown, ctx: Context) =>
        (kept = this.readableFilter(ctx)).kind,
      reuse: async () =>
        (
          await applyReadableFilter(
            db.selectFrom("files").select("document_id"),
            "document_id",
            kept!,
          ).execute()
        ).map((row) => row.document_id),
    });
  }
}
