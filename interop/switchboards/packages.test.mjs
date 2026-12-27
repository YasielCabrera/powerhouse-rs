// The code of a package, from its installation to its end. The Worker gets it
// as an upload, and the operator of a native server approves it.
import assert from "node:assert/strict";
import { createClient as eventStreams } from "graphql-sse";
import { archive } from "../archive.mjs";
import { until } from "../target.mjs";

const CODE = `
export const Notes = ({ http }) => {
  http.get("hello/:id", { auth: "public" }, (_, { params }) =>
    Response.json({ id: params.id }));
  http.get("private", {}, () => new Response("for users"));
  http.post("echo", { auth: "public", body: "stream" }, (request) =>
    new Response(request.body, { status: 201, headers: { "x-from": "notes" } }));
  return {
    name: "notes",
    sdl: \`
      type Query { note(id: String!): String drive: String count: Int! things: [Thing!]! }
      type Mutation { retitle(id: String!, to: String!): String! nested: Nested! }
      type Nested { name(id: String!, to: String!): String! }
      type Subscription { tick(to: Int!): Int! }
      union Thing = Book | Pen
      type Book { title: String! }
      type Pen { color: String! }\`,
    resolvers: {
      Query: { note: async (_, { id }, { clients }) =>
        (await clients.read.get(id)).state.global.name,
        drive: (_, __, { driveId }) => driveId,
        count: (_, __, ctx) => (ctx.count = (ctx.count ?? 0) + 1),
        things: () => new Set([{ title: () => "One" }, Promise.resolve({ color: "red" })]) },
      Thing: { __resolveType: (thing) => (thing.title ? "Book" : "Pen") },
      Nested: { name: async (_, { id, to }, { clients }) => {
        await clients.write.rename(id, to);
        return (await clients.read.get(id)).header.name;
      } },
      Mutation: { nested: () => ({}), retitle: async (_, { id, to }, { clients }) => {
        const input = { name: to };
        await clients.write.execute(id, "main", [{ type: "RENAME_SPRINT", scope: "global", input }]);
        return (await clients.read.get(id)).state.global.name;
      } },
      Subscription: { tick: { async *subscribe(_, { to }) {
        for (let tick = 1; tick <= to; tick++) yield { tick };
      } } },
    },
  };
};
export const Clock = { name: "clock", run: () => console.log("the job ran") };
export const processorFactory = async () => async () => [{
  id: "names",
  filter: { documentId: ["*"], branch: ["main"], scope: ["global"], documentType: ["lab/sprint"] },
  processor: {
    async onOperations(operations) {
      for (const { operation } of operations) console.log("processed", operation.action.input.name);
    },
    async onDisconnect() {},
  },
}];`;
const part = (kind, name, options = {}) => ({
  kind,
  path: "code.mjs",
  export: name,
  options,
});
const version = (number) =>
  archive(
    "@team/notes",
    {
      "code.mjs": `${CODE}\n// ${number}`,
      "package.json": JSON.stringify({ version: `1.0.${number}` }),
    },
    {
      extensions: [
        part("subgraph", "Notes"),
        part("job", "Clock", { name: "clock", intervalMs: 500 }),
        part("processor", "processorFactory", { name: "names", revision: "1" }),
      ],
    },
  );

export const tests = [
  [
    "Its graph, routes, job and processor until it is removed",
    { own: true, one: "only with the documents of its own object" },
    async ({ start }) => {
      const server = await start({ node: { examples: true } });
      const pack = version(1);
      await server.offer(pack);
      const listed = async (one = server) =>
        (await one.query("{ Packages { installedPackages { name version } } }"))
          .Packages.installedPackages;
      assert.deepEqual(await listed(), []);
      const NOTE = "query ($id: String!) { note(id: $id) }";
      const parent = await server.drive();
      const id = await server.create({ parent });
      assert.equal((await server.ask(NOTE, { id })).status, 400);

      const change = (call, init) =>
        server.ask(`mutation { Packages { ${call} } }`, {}, init);
      const install = `installPackage(name: "@team/notes") { package { name version } }`;
      const authorization = await server.people.second.token();
      const refused = await change(install, { headers: { authorization } });
      assert.equal(refused.errors[0].extensions.code, "FORBIDDEN");
      const own = { name: "@team/notes", version: "1.0.1" };
      const { data, errors } = await change(install);
      assert.equal(errors, undefined, JSON.stringify(errors));
      assert.deepEqual(data.Packages.installPackage.package, own);
      await server.everywhere(async (one) => {
        assert.deepEqual(await listed(one), [own]);
        assert.equal(typeof (await one.query(NOTE, { id })).note, "string");
      });

      await server.edit(id, "One");
      const retitle = `mutation ($id: String!) { retitle(id: $id, to: "Two") }`;
      assert.equal((await server.query(retitle, { id })).retitle, "Two");
      assert.equal((await server.query(NOTE, { id })).note, "Two");
      const nested = `($id: String!) { nested { name(id: $id, to: "Three") } }`;
      const renamed = await server.query(`mutation ${nested}`, { id });
      assert.equal(renamed.nested.name, "Three");
      const shared = `{ drive a: count b: count
        things { __typename ... on Book { title } ... on Pen { color } } }`;
      const things = [
        { __typename: "Book", title: "One" },
        { __typename: "Pen", color: "red" },
      ];
      for (const drive of [parent, null]) {
        const headers = drive ? { "drive-id": drive } : {};
        const { data } = await server.ask(shared, {}, { headers });
        assert.deepEqual([data.drive, data.things], [drive, things]);
        // Both fields run at the same time.
        assert.deepEqual([data.a, data.b].sort(), [1, 2]);
      }
      // Its code has the rights of the caller.
      const { errors: hidden } = await server.ask(
        NOTE,
        { id },
        { headers: { authorization } },
      );
      assert(
        hidden,
        "a package showed a document that the caller may not read",
      );
      await until("the processor", () =>
        server.server.log().includes("processed Two"),
      );
      await until("the job", () => server.server.log().includes("the job ran"));

      const route = (path, init) =>
        server.fetch("/api/@team/notes/" + path, init);
      assert.deepEqual(await (await route("hello/a%20b")).json(), {
        id: "a b",
      });
      assert.equal((await route("nothing")).status, 404);
      assert.equal(await (await route("private")).text(), "for users");
      assert.equal(
        (await route("private", { headers: { authorization: undefined } }))
          .status,
        401,
      );
      const body = Buffer.alloc(300_000, "añ€");
      const echo = await route("echo", { method: "POST", body });
      assert.deepEqual(
        [echo.status, echo.headers.get("x-from")],
        [201, "notes"],
      );
      assert(body.equals(Buffer.from(await echo.arrayBuffer())));

      const stream = eventStreams({
        url: server.url + "/graphql/stream",
        headers: server.headers,
        retryAttempts: 0,
      });
      const ticks = [];
      for await (const event of stream.iterate({
        query: "subscription { tick(to: 3) }",
      }))
        ticks.push(event.data?.tick);
      assert.deepEqual(ticks, [1, 2, 3]);

      await server.restart();
      await server.everywhere((one) =>
        until("the start of the package", async () => {
          return (await one.text("/ready")) === "OK";
        }),
      );
      assert.equal((await server.query(NOTE, { id })).note, "Two");
      await change(`uninstallPackage(name: "@team/notes")`);
      await server.everywhere(async (one) => {
        assert.deepEqual(await listed(one), []);
        assert.equal((await one.ask(NOTE, { id })).status, 400);
        const gone = await one.fetch("/api/@team/notes/hello/a");
        assert.equal(gone.status, 404);
      });
      assert.equal((await server.read(id)).name, "Two");
    },
  ],
];
