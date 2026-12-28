// A subgraph with the features that need more than the fields of an object.
/** The arguments as a text. The order of their names has no meaning. */
const facts = (args: object) =>
  JSON.stringify(args, (_, value) =>
    value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.entries(value).sort())
      : value,
  );
type Context = { added?: string[] };
type Info = { operation: { operation: string } };

export class Shop {
  name = "shop";
  path = "";
  sdl = `
    input Line { sku: Sku!, more: [Sku!], extra: JSONObject, wallet: EthereumAddress }
    enum Size { SMALL }
    extend enum Size { LARGE }
    extend input Line { size: Size = SMALL }
    type Pen { ink: String }
    type Cup { volume: Int }
    union Ware = Pen
    extend union Ware = Cup
    type Query {
      find(sku: Sku, range: Range, lines: [Line!]): String
      free(extra: JSONObject, wallet: EthereumAddress, page: URL, at: DateTime): String
      grow(text: Growing): String
      span(span: Span): String
      wares: [Ware]
      made: [Ware]
    }
    type Cart { add(sku: Sku!): [String!]!, operation: String, again: Cart }
    type Mutation { order(sku: Sku!): String, cart: Cart }
  `;
  resolvers = {
    Query: {
      find: (_: unknown, args: object) => facts(args),
      free: (_: unknown, args: object) => facts(args),
      grow: (_: unknown, args: object) => facts(args),
      span: (_: unknown, args: object) => facts(args),
      wares: () => [
        { __typename: "Pen", ink: "blue" },
        { __typename: "Cup", volume: 3 },
      ],
      made: () => [{ ink: "red" }, { volume: 5 }],
    },
    Ware: {
      __resolveType: (ware: object) => ("ink" in ware ? "Pen" : "Cup"),
    },
    Cart: {
      // All fields of one operation have the same context.
      add: (_: unknown, { sku }: { sku: string }, ctx: Context) => [
        ...(ctx.added = [...(ctx.added ?? []), sku]),
      ],
      operation: (_: unknown, _args: object, _ctx: Context, info: Info) =>
        info.operation.operation,
      again: () => ({}),
    },
    Mutation: {
      order: (_: unknown, args: object) => facts(args),
      cart: () => ({}),
    },
  };
}
