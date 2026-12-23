import type { IReactorClient } from "@powerhousedao/reactor";
import type { IHttpScope } from "@powerhousedao/shared/processors";
import { once } from "node:events";

// A package factory can mount ordinary Fetch and Node handlers as well as
// resolvers. Only the active package can address its webhook registration.
export async function Routes({
  http,
  reactorClient,
}: {
  http: IHttpScope;
  reactorClient: IReactorClient;
}) {
  const route: ReturnType<IHttpScope["get"]> = http.get(
    "projects/:id",
    { auth: "public" },
    (req, ctx) =>
      Response.json({
        name: http.owner,
        url: route.url,
        route: ctx.params.id,
        origin: ctx.transport.baseUrl,
        request: req.url,
        team: req.headers.get("x-team"),
        actor: ctx.user?.address ?? null,
        secret: req.headers.get("authorization"),
      }),
  );
  http.get("me", (_, ctx) =>
    Response.json({ address: ctx.user?.address, enabled: ctx.authEnabled }),
  );
  http.get(
    "try",
    { auth: "renown-optional" },
    (_, ctx) => new Response(ctx.user?.address ?? "guest"),
  );
  http.post(
    "echo",
    {
      body: "raw",
      maxBodyBytes: 32,
      auth: async (req) =>
        req.headers["x-pass"] === "allow"
          ? { authorized: true }
          : { authorized: false, status: 403, message: "denied" },
    },
    async (req, ctx) => {
      const raw = Buffer.from(await req.arrayBuffer());
      return new Response(
        raw.equals(ctx.rawBody!) ? raw.toString("hex") : "different",
      );
    },
  );
  http.nodeRoute({
    method: ["POST", "PUT"],
    path: "node",
    auth: "public",
    handler: async (req, res) => {
      const chunks = [];
      for await (const data of req) chunks.push(data);
      res.setHeader("x-host", "node");
      res.statusCode = 201;
      res.end(Buffer.concat(chunks));
    },
  });
  http.get(
    "nested",
    { auth: "public", prefix: true },
    (req) => new Response(new URL(req.url).pathname),
  );
  http.post(
    "pipe",
    { auth: "public", body: "stream", maxBodyBytes: 1 },
    (req) => new Response(req.body, { headers: { "x-stream": "fetch" } }),
  );
  http.nodeRoute({
    path: "pipe-node",
    method: "POST",
    auth: "public",
    handler: async (req, res) => {
      res.setHeader("x-stream", "node");
      for await (const bytes of req)
        if (!res.write(bytes)) await once(res, "drain");
      res.end();
    },
  });
  let running = 0,
    aborted = 0;
  http.get(
    "events",
    { auth: "public" },
    (_, ctx) =>
      new Response(
        new ReadableStream<Uint8Array>({
          start(stream) {
            running++;
            stream.enqueue(new TextEncoder().encode("ready\n"));
            ctx.signal.addEventListener(
              "abort",
              () => {
                running--;
                aborted++;
                stream.close();
              },
              { once: true },
            );
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      ),
  );
  let held = 0;
  let handled = 0;
  let release = () => {};
  http.get("status", { auth: "public" }, () =>
    Response.json({ running, aborted, held, handled }),
  );
  http.get("release", { auth: "public" }, () => {
    release();
    return new Response();
  });
  const stale = http.get("old", { auth: "public" }, () => new Response("old"));
  stale.dispose();
  const hooks = await http.webhooks.register({
    name: "confirm",
    defaults: {
      methods: ["POST"],
      maxBodyBytes: 256,
      challengeField: "echo",
      dedupe: { field: { body: "event.id" } },
    },
    policyFor(key) {
      if (key === "off") return undefined;
      return {
        verify: {
          scheme: "hmac-timestamped",
          secret: "test-only",
          header: "x-confirm",
        },
      };
    },
    async onRequest({ key, raw, headers, body, queryParams }) {
      if (queryParams.fail === "exit") process.exit(1);
      if (queryParams.fail === "throw") throw new Error("broken handler");
      if (queryParams.fail === "hold") {
        await new Promise<void>((resolve) => {
          release = resolve;
          held++;
        });
        // A call that the host ended can use no service.
        await reactorClient.getDocumentModelModules();
      }
      if (queryParams.skip === "true")
        return { status: 503, unprocessed: true };
      return {
        status: 202,
        headers: { "x-observed": String(++handled) },
        contentType: "application/json",
        body: JSON.stringify({ key, body, raw: raw.toString(), headers }),
      };
    },
  });
  return {
    name: "routes",
    typeDefs:
      "type Query { hookList: String! } type Mutation { arm(key:String!): String!, revoke(key:String!): Boolean! }",
    resolvers: {
      Query: { hookList: async () => JSON.stringify(await hooks.list()) },
      Mutation: {
        arm: async (_: unknown, { key }: { key: string }) =>
          JSON.stringify(await hooks.endpointFor(key)),
        revoke: async (_: unknown, { key }: { key: string }) => {
          await hooks.revoke(key);
          return true;
        },
      },
    },
  };
}
export function Conflicting({ http }: { http: IHttpScope }) {
  http.get("a/:id", () => new Response("one"));
  http.get("a/:other", () => new Response("two"));
  return {
    name: "bad",
    typeDefs: "type Query { ok: Boolean! }",
    resolvers: { Query: { ok: () => false } },
  };
}
