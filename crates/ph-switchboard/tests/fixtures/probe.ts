// A package that reports what its host gives to it.
import { BaseSubgraph, ForbiddenError } from "@powerhousedao/reactor-api";
import { GraphQLError, parse } from "graphql";
import type { IRelationalDb } from "@powerhousedao/shared/processors";
import { Migrator, sql } from "kysely";
import { appendFileSync } from "node:fs";
import { get } from "node:http";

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

const nested = (depth: number): unknown => (depth ? [nested(depth - 1)] : 1);
/** The errors that a resolver can throw. The input can hold a code. */
const errors: Record<string, (host: any) => unknown> = {
  budget: () =>
    new GraphQLError("Budget exceeded", {
      extensions: { code: "BUDGET_EXCEEDED", limit: 5 },
    }),
  forbidden: () => new ForbiddenError("no access here"),
  plain: () => new Error("UNAUTHENTICATED and FORBIDDEN are words"),
  text: () => "only a text",
  secret() {
    const secret = process.env.PROBE_SECRET!;
    const extensions = { code: "OWN", list: [{ ["of " + secret]: secret }] };
    return new GraphQLError("The key " + secret, { extensions });
  },
  large: () =>
    new GraphQLError("Too much", {
      extensions: { code: "OWN", text: "x".repeat(20_000) },
    }),
  deep: () =>
    new GraphQLError("Too deep", {
      extensions: { code: "OWN", nested: nested(2000) },
    }),
  circular() {
    const extensions: Record<string, unknown> = { code: "OWN" };
    extensions.self = extensions;
    return new GraphQLError("Around", { extensions });
  },
  missing: ({ ctx }) => ctx.clients.read.get("no-such-document"),
  write: ({ ctx }) => ctx.clients.write,
};
async function raise(input: string, host: unknown): Promise<never> {
  if (errors[input]) throw await errors[input](host);
  const extensions = { code: input, detail: "of the package" };
  throw new GraphQLError("FORBIDDEN is a word", { extensions });
}

const actions: Record<string, (input: string, host: any) => unknown> = {
  /** Ask each URL in some ways. Gives the status or the code of the error. */
  async reach(list) {
    const code = (error: any) => (error.cause ?? error).code ?? String(error);
    const ways = [
      async (url: string) => (await fetch(url)).status,
      (url: string) =>
        new Promise((done, fail) =>
          get(url, (answer) => done(answer.resume().statusCode)).on(
            "error",
            fail,
          ),
        ),
    ];
    const urls = list.split(" ");
    const ask = (url: string) =>
      Promise.all(ways.map((way) => way(url).catch(code)));
    return Object.fromEntries(
      await Promise.all(urls.map(async (url) => [url, await ask(url)])),
    );
  },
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
  raise,
  headers: (_, { ctx }) => ctx.headers,
  process: () => process.pid,
  ended: () => ended,
  /** Many calls of a host service that wait at the same time. */
  async documents(count, { ctx }) {
    const one = () => ctx.clients.read.find({ type: "none" });
    return (await Promise.all(Array.from({ length: +count }, one))).length;
  },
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
  /** Node cannot end only its worker for a block of this size. */
  fillAtOnce() {
    return Array.from({ length: 3e7 }, (_, i) => i + 0.5).length;
  },
  /** Keep a page of documents for a later request. */
  async keep(_, { ctx }) {
    const paging = { cursor: "", limit: 1 };
    page = await ctx.clients.read.find({}, undefined, paging);
    return page.results.length + (await page.next()).results.length;
  },
  kept: () => page.next(),
  crash(text) {
    setTimeout(function crashOfTheProbe() {
      throw new Error(text);
    });
    return new Promise(() => {});
  },
};

let page: any;
/** The subscriptions whose cleanup ran. */
const ended: string[] = [];
const pause = (milliseconds: number) =>
  new Promise((resolve) => setTimeout(resolve, milliseconds));

const every = (milliseconds: number) =>
  async function* (input: string) {
    try {
      for (let tick = 0; ; tick++) {
        yield { tick, process: process.pid };
        await pause(milliseconds);
      }
    } finally {
      ended.push(input);
    }
  };

const streams: Record<string, (input: string, host: any) => any> = {
  /** The headers of the request that subscribed, twice. */
  async *headers(_, { ctx }) {
    yield ctx.headers;
    yield ctx.headers;
  },
  ticks: every(20),
  /** For many subscriptions, whose events together fill one socket. */
  slowTicks: every(500),
  async *fail(text) {
    yield "first";
    throw new Error(text);
  },
  raise,
  async *raiseLater(input, host) {
    yield "first";
    await raise(input, host);
  },
  refuse(text) {
    throw new Error(text);
  },
  /** It never starts, and it closes its listener when the client leaves. */
  async slowStart(input, { ctx }) {
    const stop = ctx.clients.read.subscribe({}, () => {});
    ctx.signal.addEventListener("abort", () => {
      stop();
      ended.push(input);
    });
    await new Promise(() => {});
  },
  /** It waits for the server all the time, also when the client leaves. */
  async *busy(_, { ctx }) {
    yield "ready";
    for (;;) {
      ctx.clients.read.subscribe({}, () => {})();
      await pause(0);
    }
  },
  /** Its listener starts a read and does not wait for it. */
  async *changes(_, { ctx }) {
    const names: string[] = [];
    let wake = () => {};
    const stop = ctx.clients.read.subscribe({}, ({ documents }: any) => {
      void ctx.clients.read.get(documents[0].header.id).then((doc: any) => {
        names.push(doc.header.name);
        wake();
      });
    });
    try {
      yield "ready";
      for (;;) {
        while (names.length) yield names.shift();
        await new Promise<void>((resolve) => (wake = resolve));
      }
    } finally {
      stop();
    }
  },
  /** It never gives an event, and its cleanup never runs. */
  async *silent() {
    await new Promise(() => {});
  },
  async *large(input) {
    try {
      for (;;) yield "x".repeat(500_000);
    } finally {
      ended.push(input);
    }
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
      type Subscription { ${field}(action: String, input: String): String! }`,
    );
    const run = async (_: unknown, { action, input }: any, ctx: unknown) =>
      JSON.stringify((await actions[action]!(input, { args, ctx })) ?? null);
    const subscribe = (_: unknown, { action, input }: any, ctx: unknown) =>
      streams[action ?? "headers"]!(input, { args, ctx });
    const resolve = (event: unknown) => JSON.stringify(event);
    this.resolvers = {
      Query: { [field]: run },
      Subscription: { [field]: { subscribe, resolve } },
    } as BaseSubgraph["resolvers"];
  }
  override async onSetup() {
    report("subgraph");
  }
}

/** A subgraph whose setup fails when the variable is set. */
export class Fragile extends Probe {
  override async onSetup() {
    const { PROBE_SECRET } = process.env;
    if (PROBE_SECRET)
      throw new Error("cannot reach the vendor\nwith " + PROBE_SECRET);
  }
}
/** A subgraph with a route that takes more than the server allows. */
export class LargeRoute extends Probe {
  override async onSetup() {
    const options = { auth: "public", maxBodyBytes: 200 * 2 ** 20 } as const;
    this.http.post("large", options, () => new Response());
  }
}
/** A route that fails with a text of its environment. */
export class BadRoute extends Probe {
  override async onSetup() {
    this.http.get("bad", { auth: "public" }, () =>
      actions.fail!("PROBE_SECRET", {}),
    );
  }
}
/** Packages with this subgraph share the type `Money`. */
export class Ledger extends BaseSubgraph {
  name: string;
  typeDefs: BaseSubgraph["typeDefs"];
  resolvers: BaseSubgraph["resolvers"];
  constructor(args: any, amount = "Int") {
    super(args);
    const { name, prefix } = args.options;
    this.name = name;
    this.typeDefs = parse(`
      type Query { ${prefix}: Money! }
      type Money { amount: ${amount}, owner: String! }
    `);
    const owner = (money: { amount: number }) => `${prefix} ${money.amount}`;
    this.resolvers = {
      Query: { [prefix]: () => ({ amount: 5 }) },
      Money: { owner },
    } as BaseSubgraph["resolvers"];
  }
}
/** Another `Money` than that of `Ledger`. */
export class OtherLedger extends Ledger {
  constructor(args: any) {
    super(args, "String");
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
/** A job can be an object, too. */
export const jobObject = { run: () => job() };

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

const failure = (run: () => unknown) => {
  try {
    run();
    return null;
  } catch (error) {
    return (error as Error).message;
  }
};
/** What the plugin `tunnel` decides by. */
const facts = ({ api }: any) => ({
  policy: api.authorizationService.config.policy,
  admins: api.authorizationService.config.admins,
  defaultProtection: api.authorizationService.config.defaultProtection,
  identityResolved: api.authService !== undefined,
  requireAuthenticatedCaller: api.requireAuthenticatedCaller,
  ready: api.readiness.isReady(),
});
const seen: { refused: unknown[]; [name: string]: unknown } = { refused: [] };

/** A plugin that uses the host as the official Portle plugin does. */
export const tunnel = {
  name: "tunnel",
  appliesTo: "switchboard",
  hooks: {
    onHttpMounting(ctx: any) {
      seen.mounting = facts(ctx);
    },
    onSubgraphsRegistering(ctx: any) {
      const graph = {
        name: "tunnel",
        typeDefs: `type Query { tunnel: String! facts(id: String!): String! }
          type Subscription { tunnelStart: String }`,
        relationalDb: ctx.api.relationalDb,
        resolvers: {
          Subscription: {
            tunnelStart: (_: unknown, input: unknown, ctx: unknown) =>
              streams.slowStart!("tunnel", { ctx }),
          },
          Query: {
            tunnel: () => "up",
            async facts(_: unknown, { id }: { id: string }, { user }: any) {
              const address = user?.address;
              const { api } = ctx;
              return JSON.stringify({
                ...seen,
                request: facts(ctx),
                configFile: ctx.options.configFile,
                canRead: await api.authorizationService.canRead(id, address),
                filter: api.readableDocuments.filterFor(address).kind,
              });
            },
          },
        },
      };
      const register = (...args: unknown[]) =>
        ctx.graphqlManager.registerSubgraphInstance(graph, ...args);
      seen.refused.push(
        failure(() => register("other", false)),
        failure(() => register("graphql", true)),
      );
      ctx.lateSubgraphs.push(register("graphql", false));
    },
    onDrivesReady(ctx: any) {
      seen.drives = facts(ctx);
      const { graphqlManager } = ctx.api;
      const late = () => graphqlManager.registerSubgraphInstance({}, "graphql");
      seen.refused.push(failure(late));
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
