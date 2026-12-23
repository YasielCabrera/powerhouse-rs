// The real JS MCP client talks to both Rust transports.
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { withSwitchboard } from "./managed.mjs";
import assert from "node:assert/strict";

function stdio(...args) {
  return new StdioClientTransport({
    command: process.env.PH_MCP ?? "target/debug/ph-mcp",
    args: ["--memory", ...args],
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

async function exercise(client, call) {
  const { tools } = await client.listTools();
  assert.equal(tools.length, 9);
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
    assert.equal((await client.listTools()).tools.length, 8);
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
  "PASS  TypeScript MCP over stdio, 6/8/9 tool tiers, action allowlist, atomic validation, counted undo, reducer errors, deletion",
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
      assert.equal((await client.listTools()).tools.length, 9);
      assert.deepEqual(await call("getDrives"), { drives: [] });
      await call("createDocument", { documentType: "lab/sprint" }, true);
    },
  );
  const transport = new StreamableHTTPClientTransport(endpoint, {
    requestInit: { headers: { authorization } },
  });
  await connect(transport, async (client, call) => {
    await exercise(client, call);
    await revoke();
    assert.equal(
      (await fetch(endpoint, { method: "POST", headers: { authorization } }))
        .status,
      401,
    );
  });
});
console.log(
  "PASS  TypeScript MCP over HTTP with and without a token, wrong origin, invalid token and in-flight credential revocation",
);
