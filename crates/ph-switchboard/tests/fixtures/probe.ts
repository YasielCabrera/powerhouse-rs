// A package that reports what its host gives to it.
import { BaseSubgraph } from "@powerhousedao/reactor-api";
import { parse } from "graphql";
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
      `type Query { ${field}(action: String!, input: String!): String! }`,
    );
    const run = async (_: unknown, { action, input }: any, ctx: unknown) =>
      JSON.stringify((await actions[action]!(input, { args, ctx })) ?? null);
    this.resolvers = { Query: { [field]: run } };
  }
  override async onSetup() {
    report("subgraph");
  }
}

export function processorFactory() {
  report("processor");
  return () => [];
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
