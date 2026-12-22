// A package without dependencies, for scripts/container.mjs.
export class Hello {
  name = "hello";
  typeDefs = "type Query { hello(name: String!): String! }";
  resolvers = {
    Query: {
      hello: (_: unknown, { name }: { name: string }) =>
        `Hello ${name}, from Node ${process.version}`,
    },
  };
}
