// Resolvers that use what GraphQL for JavaScript permits: a shared context,
// values that are no JSON yet, and types that only the code knows.
const sprint = "lab/sprint";
type Context = any;
type Info = any;

const typeDefs = `
  scalar Money
  enum Size { SMALL LARGE }
  interface Named { name: String! }
  type Cat implements Named { name: String! lives: Int! friend: Pet }
  type Dog implements Named { name: String! size(unit: Size = LARGE): Size! }
  union Pet = Cat | Dog
  input Order { price: Money! sizes: [Size!] }
  type Lazy {
    promised: String!
    method(times: Int! = 2): String!
    getter: String!
    set: [Int!]!
    children: [Lazy!]!
    left: String!
    absent: String
  }
  type Info {
    operation: String! path: [String!]! returnType: String! alias: String
    argument: String! variables: String! schema: String!
  }
  type Notes {
    create(name: String!): String! operation: String! again: Notes!
    replace(name: String!, strict: Boolean!): String!
    createAndRead(id: String!): String!
  }
  type Tree implements Named {
    name: String! children: [Tree!]! first: Tree inches(size: Size!): Int!
    calls: Int! late: String broken: String
  }
  type Tick { n: Int! context: Int! }
  type Query {
    count: Int!
    later: Later!
    drive: String
    notes: Notes!
    lazy: Lazy!
    many: [Lazy!]!
    failing: Lazy
    pet(name: String!): Pet
    pets: [Pet!]!
    named: [Named!]!
    unknown: Pet
    info(text: String!): Info!
    order(order: Order!): String!
    price: Money!
    sizes: [Size!]!
    unawaited: Int!
    remembered: Int!
    calls: Int!
    spread: [String!]!
    names: [String!]!
    tree: Tree!
  }
  type Later { count: Int! signal: Boolean! }
  type Mutation { notes: Notes! forget(name: String!): Boolean! refused: Boolean! }
  type Subscription { empty: Int tick: Tick! plain: Tick! }
`;

class Tree {
  children: Tree[] = [];
  count = 0;
  constructor(
    readonly name: string,
    readonly parent?: Tree,
  ) {
    parent?.children.push(this);
  }
  get first() {
    return this.children[0];
  }
  inches({ size }: { size: unknown }) {
    return size === large ? large.inches : size;
  }
  calls() {
    return ++this.count;
  }
  get late() {
    return new Promise((_, fail) => setTimeout(fail, 20, new Error("late")));
  }
  get broken(): string {
    throw new Error("broken");
  }
}
class Lazy {
  promised = Promise.resolve("kept");
  set = new Set([1, 2]);
  constructor(readonly depth = 1) {}
  method({ times }: { times: number }) {
    return Promise.resolve("m".repeat(times));
  }
  get getter() {
    return "got";
  }
  get children() {
    return this.depth ? new Set([new Lazy(this.depth - 1)]).values() : [];
  }
}
const pets = [
  { name: "Tom", lives: 9, friend: () => ({ name: "Rex", large: true }) },
  { name: "Rex", large: true },
];
const money = {
  name: "Money",
  parseValue(value: unknown) {
    if (typeof value !== "string") throw new Error("Money is a text");
    return { cents: Math.round(Number(value) * 100) };
  },
  serialize: ({ cents }: { cents: number }) => (cents / 100).toFixed(2),
};
const next = (ctx: Context) => (ctx.count = (ctx.count ?? 0) + 1);
const notes = {
  create: async (_: unknown, { name }: { name: string }, ctx: Context) =>
    (await ctx.clients.write.createEmpty(sprint, { name })).documentId,
  replace: async (_: unknown, { name, strict }: any, ctx: Context) => {
    const { read, write } = ctx.clients;
    const { documentId } = await write.createEmpty(sprint, { name });
    const goal = { type: "SET_GOAL", scope: "global", input: { goal: name } };
    try {
      await write.execute(documentId, "main", [goal]);
    } catch (error) {
      if (strict) throw error;
    }
    return (await read.get(documentId)).header.name;
  },
  createAndRead: async (_: unknown, { id }: { id: string }, ctx: Context) => {
    const { read, write } = ctx.clients;
    try {
      await write.createEmpty(sprint, { name: "New" });
    } catch {
      // The document is not important.
    }
    return (await read.get(id)).header.name;
  },
  operation: (_: unknown, _args: unknown, _ctx: Context, info: Info) =>
    info.operation.operation,
  again: () => ({}),
};
const large = { inches: 40 };
let kept = 0;
let calls = 0;

export const Resolvers = {
  name: "resolvers",
  typeDefs,
  resolvers: {
    Money: money,
    Size: { SMALL: 1, LARGE: large },
    Notes: notes,
    Pet: {
      __resolveType: (value: object, ctx: Context, info: Info) => {
        if (!ctx.clients || !info.operation) throw new Error("no context");
        return "lives" in value ? "Cat" : "large" in value ? "Dog" : undefined;
      },
    },
    Cat: { __isTypeOf: (value: object) => "lives" in value },
    Dog: {
      __isTypeOf: (value: object) => Promise.resolve("large" in value),
      size: (dog: { large: boolean }, { unit }: { unit: unknown }) =>
        dog.large ? unit : 1,
    },
    Lazy: { left: (lazy: { promised: string }) => lazy.promised },
    Later: {
      count: (_: unknown, _args: unknown, ctx: Context) => next(ctx),
      signal: (_: unknown, _args: unknown, ctx: Context) => ctx.signal.aborted,
    },
    Tick: {
      context: (_: unknown, _args: unknown, ctx: Context) => next(ctx),
    },
    Query: {
      count: (_: unknown, _args: unknown, ctx: Context) => next(ctx),
      later: () => ({}),
      drive: (_: unknown, _args: unknown, ctx: Context) => ctx.driveId,
      notes: () => ({}),
      lazy: () => new Lazy(),
      many: () => new Set([new Lazy(0), Promise.resolve(new Lazy(0))]),
      failing: () => ({ promised: Promise.reject(new Error("broken")) }),
      pet: (_: unknown, { name }: { name: string }) =>
        pets.find((pet) => pet.name === name),
      pets: () => new Set(pets),
      named: () => [...pets, { __typename: "Cat", name: "Kit", lives: 1 }],
      unknown: () => ({ name: "Bird" }),
      info(_: unknown, { text }: { text: string }, _ctx: Context, info: Info) {
        const path = [];
        for (let at = info.path; at; at = at.prev) path.unshift(at.key);
        const [node] = info.fieldNodes;
        let schema = "present";
        try {
          void info.schema;
        } catch (error) {
          schema = (error as Error).message;
        }
        return {
          operation: `${info.operation.operation} ${info.operation.name.value}`,
          path,
          returnType: String(info.returnType),
          alias: node.alias?.value,
          argument: `${node.arguments[0].name.value}=${node.arguments[0].value.value}`,
          variables: JSON.stringify(info.variableValues),
          schema: `${text} ${schema}`,
        };
      },
      order: (_: unknown, { order }: { order: any }) =>
        JSON.stringify([order.price.cents, order.sizes]),
      price: () => ({ cents: 1250 }),
      sizes: () => [1, large],
      unawaited(_: unknown, _args: unknown, ctx: Context) {
        void ctx.clients.read
          .find({ type: sprint })
          .then(
            (found: { results: unknown[] }) => (kept = found.results.length),
          );
        return 1;
      },
      remembered: () => kept,
      calls: () => ++calls,
      tree() {
        const root = new Tree("root");
        new Tree("leaf", root);
        return root;
      },
      names: async (_: unknown, _args: unknown, ctx: Context) => {
        const found = await ctx.clients.read.find({ type: sprint });
        return found.results.map((doc: any) => doc.header.name).sort();
      },
      spread: (_: unknown, _args: unknown, ctx: Context) =>
        Object.keys({ ...ctx.clients }),
    },
    Mutation: {
      notes: () => ({}),
      forget(_: unknown, { name }: { name: string }, ctx: Context) {
        void ctx.clients.write.createEmpty(sprint, { name });
        return true;
      },
      refused(_: unknown, _args: unknown, ctx: Context) {
        void ctx.clients.write.createEmpty("lab/unknown", {});
        void ctx.clients.read.get("nothing");
        return true;
      },
    },
    Subscription: {
      empty: {
        async *subscribe() {
          yield { empty: null };
          yield { empty: 3 };
        },
      },
      tick: {
        async *subscribe(_: unknown, _args: unknown, ctx: Context) {
          next(ctx);
          for (const n of [1, 2]) yield { tick: () => ({ n }) };
        },
      },
      plain: {
        async *subscribe() {
          yield { n: 7 };
        },
      },
    },
  },
};
