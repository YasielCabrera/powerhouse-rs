// The real JS MCP client talks to both Rust transports. Then the same calls go
// to the TypeScript endpoint, to compare the tools and the error codes.
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import {
  StdioClientTransport,
  getDefaultEnvironment,
} from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { setupMcpServer } from "@powerhousedao/reactor-mcp";
import { driveDocumentModelModule } from "@powerhousedao/shared/document-drive";
import { withSwitchboard } from "./managed.mjs";
import { startServer } from "./server.ts";
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";

function stdio(...args) {
  return new StdioClientTransport({
    command: process.env.PH_MCP ?? "target/debug/ph-mcp",
    args: ["--memory", ...args],
  });
}

/** `ph-rs mcp` passes the messages of a stdio client to a running server. */
function bridge(url, token) {
  const args = ["mcp", "--url", url];
  if (token) args.push("--token-env", "TEAM_TOKEN");
  return new StdioClientTransport({
    command: "target/debug/ph-rs",
    args,
    env: { ...getDefaultEnvironment(), TEAM_TOKEN: token ?? "" },
  });
}

async function connect(transport, run) {
  const client = new Client({
    name: "Powerhouse Rust interoperability test",
    version: "1.0.0",
  });
  try {
    await client.connect(transport);
    async function call(name, args = {}, error = false) {
      const r = await client.callTool({ name, arguments: args });
      assert.equal(Boolean(r.isError), error, JSON.stringify(r.content));
      return r.structuredContent;
    }
    await run(client, call);
  } finally {
    await client.close();
  }
}

async function exercise(client, call, remote = false) {
  const { tools } = await client.listTools();
  assert.equal(tools.length, 11 + Number(remote));
  assert.ok(
    tools.find((t) => t.name === "deleteDocument").annotations.destructiveHint,
  );
  const type = "lab/sprint";
  const { documentModels } = await call("getDocumentModels");
  assert.ok(documentModels.find((m) => m.type === type));
  assert.equal(
    (await call("getDocumentModelSchema", { type, definition: true }))
      .definition.kind,
    "powerhouse.document-model",
  );
  const { compact } = await call("getDocumentModelSchema", {
    type,
    compact: true,
  });
  assert.match(
    compact.actions.find((a) => a.type === "SET_GOAL").input,
    /goal: String!/,
  );
  const { state, operation } = await call("getDocumentModelSchema", {
    type,
    state: "global",
    operation: "SET_GOAL",
  });
  assert.match(state.schema, /SprintState/);
  assert.equal(operation.scope, "global");
  const { documentId: driveId } = await call("createDocument", {
    documentType: "powerhouse/reactor-drive",
    name: "Test drive",
  });
  assert.equal((await call("getDrive", { driveId })).drive.id, driveId);
  assert.equal((await call("getDrives")).drives.length, 1);
  const { documentId } = await call("createDocument", {
    documentType: type,
    name: "Planning",
    driveId,
  });
  assert.equal(
    (await call("getDocuments", { parentId: driveId })).documents[0].id,
    documentId,
  );
  const apply = (actions, error = false) =>
    call("addActions", { documentId, actions }, error);
  const goal = (goal) => ({ type: "SET_GOAL", input: { goal } });
  const value = async () =>
    (await call("getDocument", { documentId, filter: "$.global.goal" }))
      .document.state;
  await apply([goal("never"), goal(9), { type: "DELETE_DOCUMENT" }], true);
  assert.equal(await value(), "");
  const r = await apply([
    goal("first"),
    goal("second"),
    { type: "UNDO", input: { count: 2 } },
    { type: "REDO" },
  ]);
  assert.equal(r.success, true);
  assert.equal(r.results.length, 4);
  assert.equal(r.results[2].operationIndex, 3);
  assert.equal(await value(), "first");
  const fail = await apply([
    { type: "COMPLETE_TASK", input: { id: "unknown" } },
    goal("recover"),
  ]);
  assert.equal(fail.success, false);
  assert.equal(fail.results[0].error.code, "MISSING_TASK");
  assert.equal(await value(), "recover");
  await call("deleteDocument", { id: documentId });
  await call("getDocument", { documentId }, true);
  assert.equal((await call("getDocuments", { driveId })).documents.length, 0);
}

await connect(stdio(), async (client, call) => {
  assert.equal((await client.listTools()).tools.length, 6);
  await call("createDocument", { documentType: "lab/sprint" }, true);
});
await connect(
  stdio("--allow-writes", "--allow-action", "SET_GOAL"),
  async (client, call) => {
    assert.equal((await client.listTools()).tools.length, 9);
    const { documentId } = await call("createDocument", {
      documentType: "lab/sprint",
    });
    await call(
      "addActions",
      {
        documentId,
        actions: [{ type: "RENAME_SPRINT", input: { name: "blocked" } }],
      },
      true,
    );
    await call("deleteDocument", { documentId }, true);
  },
);
await connect(stdio("--allow-writes", "--allow-delete"), exercise);
console.log(
  "PASS  TypeScript MCP over stdio, 6/9/11 tool tiers, action allowlist, atomic validation, counted undo, reducer errors, deletion",
);
await withSwitchboard(async ({ url, authorization, revoke }) => {
  const endpoint = new URL(url + "/mcp");
  const refused = await fetch(endpoint, {
    method: "POST",
    headers: { authorization: "Bearer unknown" },
  });
  assert.equal(refused.status, 401);
  assert.equal((await refused.json()).error.code, -32000);
  assert.equal(
    (
      await fetch(endpoint, {
        method: "POST",
        headers: { authorization, origin: "https://unrelated.example" },
      })
    ).status,
    403,
  );
  // This server hides its documents from callers without a token.
  await connect(
    new StreamableHTTPClientTransport(endpoint),
    async (client, call) => {
      assert.equal((await client.listTools()).tools.length, 12);
      assert.deepEqual(await call("getDrives"), { drives: [] });
      await call("createDocument", { documentType: "lab/sprint" }, true);
    },
  );
  await connect(bridge(url, authorization), async (client, call) => {
    assert.equal((await client.listTools()).tools.length, 12);
    const type = { documentType: "lab/sprint" };
    const { documentId } = await call("createDocument", type);
    await call("getDocument", { documentId });
    await call("deleteDocument", { documentId });
    await call("getDocument", { documentId }, true);
  });
  await assert.rejects(
    connect(bridge(url, "unknown"), () => {}),
    /refused the token/,
  );
  const transport = new StreamableHTTPClientTransport(endpoint, {
    requestInit: { headers: { authorization } },
  });
  await connect(transport, async (client, call) => {
    await exercise(client, call, true);
    await revoke();
    assert.equal(
      (await fetch(endpoint, { method: "POST", headers: { authorization } }))
        .status,
      401,
    );
  });
});
console.log(
  "PASS  TypeScript MCP over HTTP with and without a token, wrong origin, invalid token, stdio bridge and in-flight credential revocation",
);

/** Accepted differences. docs/qualification.md explains each one. */
const ONLY_IN_TYPESCRIPT = ["getCodegenStatus"];
/** Only TypeScript generates code, and only Rust says that a list was cut. */
const OTHER_ANSWERS = {
  addActions: ["codegen"],
  getDocuments: ["note"],
  getDrives: ["note"],
};
/** `[TypeScript, Rust]`. TypeScript has no code when its MCP library refuses. */
const OTHER_CODES = {
  "admin: argument of a wrong type": [undefined, "INVALID_ACTION"],
  "admin: missing argument": [undefined, "INVALID_ACTION"],
  "admin: unknown tool": [undefined, "NOT_FOUND"],
};

const calls = ({ sprint, drive, site }) => {
  const act = (...actions) => ["addActions", { documentId: sprint, actions }];
  const goal = (goal) => ({ type: "SET_GOAL", input: { goal } });
  const shared = {
    "unknown document": ["getDocument", { documentId: "unknown" }],
    "unknown drive": ["getDocuments", { documentId: "unknown" }],
    "unknown document to delete": ["deleteDocument", { documentId: "unknown" }],
    "unknown document to change": [
      "addActions",
      { documentId: "unknown", actions: [goal("a")] },
    ],
    "hidden document": ["getDocument", { documentId: sprint }],
    "hidden document to delete": ["deleteDocument", { documentId: sprint }],
    "hidden document to change": act(goal("a")),
    "drive to delete": ["deleteDrive", { documentId: drive }],
    "new document": ["createDocument", { documentType: "lab/sprint" }],
    "new drive": ["addDrive", { name: "Team" }],
    "remote drive": ["addRemoteDrive", { url: "http://127.0.0.1:9/d/team" }],
  };
  const admin = {
    "unknown document": shared["unknown document"],
    "unknown document to delete": shared["unknown document to delete"],
    "unknown document to change": shared["unknown document to change"],
    "unknown drive to delete": ["deleteDrive", { documentId: "unknown" }],
    "unknown type": ["createDocument", { documentType: "a/b" }],
    "unknown type to describe": ["getDocumentModelSchema", { type: "a/b" }],
    "unknown operation": [
      "getDocumentModelSchema",
      { type: "lab/sprint", operation: "NONE" },
    ],
    "no target": ["getDocument", {}],
    "two targets": ["getDocument", { documentId: sprint, id: "other" }],
    "wrong filter": ["getDocument", { documentId: sprint, filter: "$[" }],
    "folder without a drive": [
      "createDocument",
      { documentType: "lab/sprint", parentFolder: "a" },
    ],
    "document in a document": [
      "createDocument",
      { documentType: "lab/sprint", driveId: sprint },
    ],
    "unknown action": act({ type: "NONE" }),
    "invalid input": act(goal(9)),
    "invalid scope": act({ ...goal("a"), scope: "local" }),
    "lifecycle action": act({ type: "DELETE_DOCUMENT" }),
    "invalid and forbidden action": act(goal(9), { type: "DELETE_DOCUMENT" }),
    "nothing to undo": act({ type: "UNDO" }),
    "invalid count": act({ type: "UNDO", input: { count: 0 } }),
    "refused by the reducer": act(goal("a"), {
      type: "COMPLETE_TASK",
      input: { id: "unknown" },
    }),
    "drive without a name": ["addDrive", {}],
    "drive with two names": [
      "addDrive",
      { name: "A", driveInput: { global: { name: "B" } } },
    ],
    "document as a drive": ["deleteDrive", { documentId: sprint }],
    "remote drive without a URL": ["addRemoteDrive", { url: "nowhere" }],
    "remote drive over FTP": ["addRemoteDrive", { url: "ftp://a.example/d/b" }],
    "remote drive that is missing": [
      "addRemoteDrive",
      { url: site + "/d/missing" },
    ],
    "remote drive that moved": ["addRemoteDrive", { url: site + "/d/moved" }],
    "remote drive that is a page": [
      "addRemoteDrive",
      { url: site + "/d/page" },
    ],
    "argument of a wrong type": ["getDocument", { documentId: 9 }],
    "missing argument": ["createDocument", {}],
    "unknown tool": ["none", {}],
    "new drive": ["addDrive", { name: "Team" }],
  };
  return { admin, guest: shared };
};

async function serve(handler) {
  const server = createServer(handler).listen(0, "127.0.0.1");
  await once(server, "listening");
  const url = `http://127.0.0.1:${server.address().port}`;
  const close = async () => {
    server.closeAllConnections();
    server.close();
    await once(server, "close");
  };
  return { url, close };
}

/** The outcome of a call: a code, or `ok`, or the kinds of its results. */
function outcome(result) {
  if (result.isError) return result._meta?.error?.code;
  const { results } = result.structuredContent;
  return results?.map((r) => r.error?.kind ?? "ok").join() ?? "ok";
}
/** What a client learns about a tool, except for the texts. */
const described = ({ name, title, annotations, inputSchema, outputSchema }) => {
  const { $schema, ...answer } = outputSchema;
  const own = {};
  for (const key of OTHER_ANSWERS[name] ?? [])
    if (key in answer.properties) own[key] = answer.properties[key];
  const properties = { ...answer.properties };
  for (const key of Object.keys(own)) delete properties[key];
  return {
    own: Object.keys(own),
    tool: {
      name,
      title,
      annotations,
      arguments: Object.keys(inputSchema.properties).sort(),
      required: inputSchema.required ?? [],
      answer: { ...answer, properties },
    },
  };
};
/** Prepare one server as its administrator, then make every call. */
async function answers(connection, site) {
  const open = async (caller, run) => {
    const client = new Client({ name: "comparison", version: "1.0.0" });
    await client.connect(connection(caller));
    try {
      return await run(client);
    } finally {
      await client.close();
    }
  };
  const created = await open("admin", async (client) => {
    const { tools } = await client.listTools();
    const call = async (name, args) => {
      const result = await client.callTool({ name, arguments: args });
      assert.ok(!result.isError, JSON.stringify(result));
      return result.structuredContent;
    };
    const type = { documentType: "lab/sprint" };
    const { documentId: sprint } = await call("createDocument", type);
    const { driveId: drive } = await call("addDrive", { name: "Hub" });
    const { resources } = await client.listResources();
    const names = tools.map((t) => t.name).sort();
    const text = await client.readResource({ uri: resources[0].uri });
    assert.match(text.contents[0].text, /addActions/);
    const { name } = client.getServerVersion();
    return { tools, names, sprint, drive, about: { name, resources } };
  });
  const outcomes = {};
  for (const [caller, list] of Object.entries(calls({ ...created, site })))
    await open(caller, async (client) => {
      for (const [label, [name, args]] of Object.entries(list)) {
        const result = await client
          .callTool({ name, arguments: args })
          .catch(() => ({ isError: true }));
        outcomes[`${caller}: ${label}`] = outcome(result);
      }
    });
  return { ...created, outcomes };
}

const site = await serve((request, response) => {
  if (request.url === "/d/moved")
    response.writeHead(302, { location: "/d/page" }).end();
  else if (request.url === "/d/page")
    response.writeHead(200, { "content-type": "application/json" }).end("{}");
  else response.writeHead(404).end();
});
const reference = await startServer(
  [driveDocumentModelModule],
  "powerhouse/document-drive",
);
const routes = {};
await setupMcpServer(
  {
    client: reference.client,
    syncManager: reference.syncManager,
    // TypeScript offers addRemoteDrive only to a host that lists addresses.
    remoteDriveUrls: "*",
    authorizeRequest: async (request) => {
      const admin = request.headers.authorization === "admin";
      if (request.headers.authorization === "refused")
        return {
          authorized: false,
          status: 401,
          message: "Authentication failed",
        };
      const access = {
        unrestricted: admin,
        authenticated: admin,
        canRead: async () => admin,
        canWrite: async () => admin,
        canMutate: async () => admin,
        canCreate: () => admin,
      };
      return { authorized: true, subject: {}, access };
    },
  },
  {
    mountNodeRoute: (method, path, handler) => (routes[method] = handler),
  },
);
const typescript = await serve(async (request, response) => {
  const chunks = await Array.fromAsync(request);
  const body = chunks.length && JSON.parse(Buffer.concat(chunks).toString());
  await routes[request.method](request, response, body);
});
/** What a request gets that never reaches a tool. */
async function refusals(url, bad) {
  const read = async (init) => {
    const response = await fetch(url, init);
    const { jsonrpc, error, id } = await response.json();
    return { status: response.status, jsonrpc, code: error.code, id };
  };
  const headers = { authorization: bad };
  return [await read({}), await read({ method: "POST", headers })];
}
try {
  const client = (url, tokens) => (caller) =>
    new StreamableHTTPClientTransport(new URL(url), {
      requestInit: { headers: tokens[caller] ?? {} },
    });
  const expected = await answers(
    client(typescript.url, { admin: { authorization: "admin" } }),
    site.url,
  );
  const refused = await refusals(typescript.url, "refused");
  await connect(bridge(typescript.url), async (client, call) => {
    const { tools } = await client.listTools();
    assert.deepEqual(tools.map((t) => t.name).sort(), expected.names);
    await call("getDrives");
  });
  await withSwitchboard(async ({ url, authorization }) => {
    const endpoint = url + "/mcp";
    const found = await answers(
      client(endpoint, { admin: { authorization } }),
      site.url,
    );
    assert.deepEqual(
      expected.names.filter((name) => !ONLY_IN_TYPESCRIPT.includes(name)),
      found.names,
    );
    for (const name of ONLY_IN_TYPESCRIPT)
      assert.ok(expected.names.includes(name), `${name} is no difference`);
    assert.deepEqual(found.about, expected.about);
    for (const theirs of expected.tools) {
      if (ONLY_IN_TYPESCRIPT.includes(theirs.name)) continue;
      const ours = found.tools.find((tool) => tool.name === theirs.name);
      const [left, right] = [described(theirs), described(ours)];
      assert.deepEqual(right.tool, left.tool);
      const different = [...left.own, ...right.own];
      assert.deepEqual(different, OTHER_ANSWERS[theirs.name] ?? []);
    }
    const different = {};
    for (const [label, code] of Object.entries(expected.outcomes))
      if (found.outcomes[label] !== code)
        different[label] = [code, found.outcomes[label]];
    assert.deepEqual(different, OTHER_CODES);
    // The anonymous GET of this server passes the check of the caller.
    assert.deepEqual(await refusals(endpoint, "Bearer unknown"), refused);
  });
  console.log(
    `PASS  ${expected.names.length - ONLY_IN_TYPESCRIPT.length} tools with their titles, arguments and output schemas, and ${Object.keys(expected.outcomes).length} outcomes of the TypeScript MCP endpoint, with the accepted differences ${[...ONLY_IN_TYPESCRIPT, ...Object.keys(OTHER_CODES)].join(", ")}`,
  );
} finally {
  await typescript.close();
  await reference.close();
  await site.close();
}
