// Tell which members of the host a package can read.
import { BaseSubgraph } from "@powerhousedao/reactor-api";
import { parse } from "graphql";

/** The type of the member, or the error of its use. */
const probe = (host: any, path: string) => {
  try {
    return typeof path.split(".").reduce((value, key) => value[key], host);
  } catch (error) {
    return "error: " + (error as Error).message;
  }
};

export class Contract extends BaseSubgraph {
  name = "contract";
  typeDefs = parse("type Query { graph(path: String!): String! }");
  resolvers: BaseSubgraph["resolvers"];
  constructor(args: any) {
    super(args);
    this.resolvers = {
      Query: {
        graph: (_: unknown, { path }: { path: string }, ctx: unknown) =>
          probe({ args, ctx }, path),
      },
    };
  }
}

export const plugin = {
  name: "contract-plugin",
  hooks: {
    onSubgraphsRegistering(ctx: any) {
      ctx.graphqlManager.registerSubgraphInstance({
        name: "contract-plugin",
        typeDefs: "type Query { plugin(path: String!): String! }",
        resolvers: {
          Query: {
            plugin: (_: unknown, { path }: { path: string }) =>
              probe({ ctx }, path),
          },
        },
      });
    },
  },
};
