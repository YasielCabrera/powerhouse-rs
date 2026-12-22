// A package that reports what its host gives to it.
import { BaseSubgraph } from "@powerhousedao/reactor-api";
import { parse } from "graphql";
import type { IRelationalDb } from "@powerhousedao/shared/processors";
import { Migrator, sql } from "kysely";
import { appendFileSync } from "node:fs";

/** Write what the process of this role can read from its environment. */
function report(role: string) {
  const { PROBE_JOURNAL, PROBE_SECRET, OTHER_SECRET } = process.env;
  if (!PROBE_JOURNAL) return;
  const names = Object.keys(process.env);
  appendFileSync(
    PROBE_JOURNAL,
    JSON.stringify({ role, PROBE_SECRET, OTHER_SECRET, names }) + "\n",
  );
}

type Tables = {
  notes: { id: string; text: string; tags: unknown; at: Date };
};
async function notes(db: IRelationalDb) {
  const own = await db.createNamespace<Tables>("probe");
  await own.schema
    .createTable("notes")
    .ifNotExists()
    .addColumn("id", "text", (c) => c.primaryKey())
    .addColumn("text", "text", (c) => c.notNull())
    .addColumn("tags", "jsonb")
    .addColumn("at", "timestamp")
    .execute();
  return own;
}

const actions: Record<string, (input: string, host: any) => unknown> = {
  environment: (name) => process.env[name] ?? null,
  fail: (name) => {
    throw new Error("The service refused the key " + process.env[name]);
  },
  log(text) {
    console.debug("debug " + text);
    console.info("info " + text);
    console.warn("warn " + text);
    console.error("error " + text);
    process.stdout.write("raw " + text + "\n");
  },
  flood(text) {
    const line = text.repeat(50);
    const { heapUsed } = process.memoryUsage();
    const started = performance.now();
    for (let i = 0; i < 100_000; i++) console.log(line);
    return {
      milliseconds: performance.now() - started,
      grownMb: (process.memoryUsage().heapUsed - heapUsed) / 2 ** 20,
    };
  },
  async write(id, { args }) {
    const db = await notes(args.relationalDb);
    const values = { id, text: id, tags: { of: [id] }, at: new Date(4711) };
    await db.insertInto("notes").values(values).execute();
  },
  async rows(_, { args }) {
    const own = args.relationalDb.queryNamespace("probe");
    return own.selectFrom("notes").selectAll().orderBy("id").execute();
  },
  /** A table without a namespace, which other packages also create. */
  async plain(text, { args }) {
    const db = args.relationalDb;
    const table = db.schema.createTable("plain").ifNotExists();
    await table.addColumn("text", "text").execute();
    await db.insertInto("plain").values({ text }).execute();
    return db.selectFrom("plain").selectAll().execute();
  },
  async errors(id, { args }) {
    const db = await notes(args.relationalDb);
    const row = { text: id, tags: null, at: new Date(0) };
    const failed = async (work: () => Promise<unknown>) => {
      try {
        await work();
        return null;
      } catch (error: any) {
        return error.code ?? error.message;
      }
    };
    const twice = (trx: any) =>
      trx.insertInto("notes").values([
        { id: "twice", ...row },
        { id, ...row },
      ]);
    return {
      duplicate: await failed(() => twice(db).execute()),
      rolledBack: await failed(() =>
        db.transaction().execute(async (trx) => {
          await trx
            .insertInto("notes")
            .values({ id: "lost", ...row })
            .execute();
          throw new Error("changed my mind");
        }),
      ),
      ignored: await failed(() =>
        db.transaction().execute(async (trx) => {
          await trx
            .insertInto("notes")
            .values({ id: "lost", ...row })
            .execute();
          await twice(trx)
            .execute()
            .catch(() => {});
        }),
      ),
    };
  },
  async migrate(_, { args }) {
    const db = args.relationalDb;
    const up = (step: any) =>
      step.schema.createTable("migrated").addColumn("id", "text").execute();
    const provider = { getMigrations: async () => ({ first: { up } }) };
    const migrator = new Migrator({ db, provider });
    const { results, error } = await migrator.migrateToLatest();
    return error ? String(error) : results?.map((result) => result.status);
  },
  /** More queries at once than a process may have calls of its own. */
  async together(count, { args }) {
    const one = () => sql`select 1 as one`.execute(args.relationalDb);
    return (await Promise.all(Array.from({ length: +count }, one))).length;
  },
  /** A transaction that is still open when the call is over its limit. */
  async hold(_, { args }) {
    await args.relationalDb.transaction().execute(async (trx: any) => {
      await sql`select 1`.execute(trx);
      await new Promise((resolve) => setTimeout(resolve, 3000));
      await sql`create table held (id text)`.execute(trx);
    });
  },
  async held(_, { args }) {
    const tables = await args.relationalDb.introspection.getTables();
    return tables.some((table: any) => table.name === "held");
  },
  text: (length) => "x".repeat(+length),
  headers: (_, { ctx }) => ctx.headers,
  process: () => process.pid,
  async wait(milliseconds) {
    await new Promise((resolve) => setTimeout(resolve, +milliseconds));
    return process.pid;
  },
  block() {
    for (;;);
  },
  async fill() {
    const kept = [];
    for (;;) {
      for (let i = 0; i < 10_000; i++) kept.push({ i, text: "x" + i });
      await new Promise((resolve) => setImmediate(resolve));
    }
  },
  crash(text) {
    setTimeout(function crashOfTheProbe() {
      throw new Error(text);
    });
    return new Promise(() => {});
  },
};

export class Probe extends BaseSubgraph {
  name: string;
  typeDefs: BaseSubgraph["typeDefs"];
  resolvers: BaseSubgraph["resolvers"];
  constructor(args: any) {
    super(args);
    const field = args.options.prefix;
    this.name = args.options.name;
    this.typeDefs = parse(
      `type Query { ${field}(action: String!, input: String!): String! }
      type Subscription { ${field}: String! }`,
    );
    const run = async (_: unknown, { action, input }: any, ctx: unknown) =>
      JSON.stringify((await actions[action]!(input, { args, ctx })) ?? null);
    // The headers of the request that subscribed, twice.
    async function* subscribe(_: unknown, _args: unknown, ctx: any) {
      yield { [field]: JSON.stringify(ctx.headers) };
      yield { [field]: JSON.stringify(ctx.headers) };
    }
    this.resolvers = {
      Query: { [field]: run },
      Subscription: { [field]: { subscribe } },
    } as BaseSubgraph["resolvers"];
  }
  override async onSetup() {
    report("subgraph");
  }
}

export async function processorFactory(host: any) {
  report("processor");
  if (!host.config.get("notes")) return () => [];
  const db = await notes(host.relationalDb);
  return (drive: { name: string }) => [
    {
      id: "notes",
      filter: {},
      processor: {
        async onDisconnect() {},
        async onOperations(operations: any[]) {
          const [{ context }] = operations as [any];
          const values = {
            id: "processor " + context.documentId,
            text: drive.name,
            tags: JSON.stringify([operations.length]),
            at: new Date(0),
          };
          await db
            .insertInto("notes")
            .values(values)
            .onConflict((conflict) => conflict.column("id").doNothing())
            .execute();
        },
      },
    },
  ];
}

/** A processor that fails with a text of its environment, or is too slow. */
export function badProcessor() {
  return (drive: { name: string }) => [
    {
      id: "bad",
      filter: {},
      processor: {
        async onDisconnect() {},
        async onOperations() {
          const { PROBE_SECRET } = process.env;
          if (PROBE_SECRET)
            throw new Error(drive.name + " refused the key " + PROBE_SECRET);
          await new Promise((resolve) => setTimeout(resolve, 60_000));
        },
      },
    },
  ];
}

export function job() {
  report("job");
  throw new Error("The job refused the key " + process.env.PROBE_SECRET);
}

export const plugin = {
  name: "probe-plugin",
  hooks: {
    transformServerOptions(options: unknown) {
      report("plugin");
      return options;
    },
    onHttpMounting({ api }: any) {
      const wait = async (request: Request) => {
        const milliseconds = new URL(request.url).searchParams.get("wait");
        return Response.json(await actions.wait!(milliseconds ?? "0", api));
      };
      api.http.get("wait", { auth: "public" }, wait);
      const headers = (request: Request) =>
        Response.json(Object.fromEntries(request.headers));
      api.http.get("headers", { auth: "public" }, headers);
      api.http.get("own-login", { auth: "custom" }, headers);
    },
  },
};

export const piece = {
  displayName: "Probe",
  auth: undefined,
  actions() {
    report("piece");
    return { look: { name: "look", displayName: "Look", props: {}, run() {} } };
  },
  triggers: () => ({}),
};
