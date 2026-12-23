// A package that writes and reads analytics.
import { BaseSubgraph } from "@powerhousedao/reactor-api";
import { AnalyticsPath } from "@powerhousedao/analytics-engine-core";
import { parse } from "graphql";
import { DateTime } from "luxon";
import { appendFileSync } from "node:fs";

const path = AnalyticsPath.fromString;
const row = (source: string) => ({
  source: path(source),
  start: DateTime.utc(2024, 3, 1),
  metric: "Count",
  value: 1,
  dimensions: { team: path("ops") },
});
/** How many rows the sources below this one have. */
async function count(store: any, source: string) {
  const query = { start: null, end: null, metrics: ["Count"] };
  const rows = await store.getMatchingSeries({
    ...query,
    select: { team: [path("ops")] },
  });
  return rows.filter((row: any) => row.source.toString().startsWith(source))
    .length;
}

const actions: Record<string, (store: any, input: string) => unknown> = {
  add: (store, input) => store.addSeriesValue(row(input)),
  count,
  /** Write down each change, and what the listener can read then. */
  watch(store, input) {
    const read = async (changed: AnalyticsPath) => {
      const source = changed.toString();
      // It works for longer than the request of the writer.
      await new Promise((resolve) => setTimeout(resolve, 50));
      const rows = await count(store, source);
      note({ watched: input, source, rows });
    };
    store.subscribeToSource(path(input), (changed: AnalyticsPath) => {
      void read(changed);
    });
  },
};
const note = (entry: object) =>
  appendFileSync(process.env.PROBE_JOURNAL!, JSON.stringify(entry) + "\n");
export class Board extends BaseSubgraph {
  name: string;
  typeDefs: BaseSubgraph["typeDefs"];
  resolvers: BaseSubgraph["resolvers"];
  constructor(args: any) {
    super(args);
    const { name, prefix, config } = args.options;
    if (config.notes) actions.watch!(args.analyticsStore, "documents");
    this.name = name;
    const field = `${prefix}(action: String!, input: String!): String!`;
    this.typeDefs = parse(`type Query { ${field} } type Mutation { ${field} }`);
    const run = async (_: unknown, { action, input }: any) =>
      JSON.stringify(
        (await actions[action]!(args.analyticsStore, input)) ?? null,
      );
    this.resolvers = {
      Query: { [prefix]: run },
      Mutation: { [prefix]: run },
    } as BaseSubgraph["resolvers"];
  }
}

/** Adds a row for each document and writes down how many rows it can read. */
export async function processorFactory({ analyticsStore }: any) {
  return () => [
    {
      id: "counter",
      filter: {},
      processor: {
        async onDisconnect() {},
        async onOperations([{ context }]: any[]) {
          const source = "documents/" + context.documentId;
          await analyticsStore.clearSeriesBySource(path(source));
          await analyticsStore.addSeriesValue(row(source));
          const rows = await count(analyticsStore, source);
          note({ source, rows });
        },
      },
    },
  ];
}

/** Has no processor of its own, and watches the rows of the other one. */
export async function watcherFactory({ analyticsStore }: any) {
  actions.watch!(analyticsStore, "documents");
  return () => [];
}
