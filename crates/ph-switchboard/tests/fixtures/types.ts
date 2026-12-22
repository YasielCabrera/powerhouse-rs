// A subgraph that names types without defining them, as on a TypeScript host.
import { BaseSubgraph, type Context } from "@powerhousedao/reactor-api";
import { parse } from "graphql";

export class Goals extends BaseSubgraph {
  name = "goals";
  typeDefs = parse(`
    type Query {
      goalClock: DateTime!
      goalEcho(value: JSONObject!): JSONObject!
      goalState(id: String!): Sprint_SprintState
    }
  `);
  resolvers = {
    Query: {
      goalClock: () => "2026-01-02T03:04:05.000Z",
      goalEcho: (_: unknown, { value }: { value: object }) => value,
      goalState: async (_: unknown, { id }: { id: string }, ctx: Context) => {
        const document = await ctx.clients.read.get(id);
        return (document.state as unknown as { global: object }).global;
      },
    },
  };
}
