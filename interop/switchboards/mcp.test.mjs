// The MCP tools. The two transports of the real client connect to `/mcp`, one
// of them through `ph-rs mcp`.
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import {
  StdioClientTransport,
  getDefaultEnvironment,
} from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { OPEN, until } from "../target.mjs";

const http = ({ url, headers }) =>
  new StreamableHTTPClientTransport(new URL(url + "/mcp"), {
    requestInit: { headers },
  });
const bridge = ({ url, token }) =>
  new StdioClientTransport({
    command: fileURLToPath(
      new URL("../../target/debug/ph-rs", import.meta.url),
    ),
    args: ["mcp", "--url", url, "--token-env", "TEAM_TOKEN"],
    env: { ...getDefaultEnvironment(), TEAM_TOKEN: token },
  });
/** Runs this with a client, and a function that gives the result of a tool or
 * its error. */
async function connected(transport, run) {
  const client = new Client({ name: "Test", version: "1.0.0" });
  await client.connect(transport);
  try {
    await run(client, async (name, args = {}) => {
      const result = await client.callTool({ name, arguments: args });
      return result.isError ? result._meta.error : result.structuredContent;
    });
  } finally {
    await client.close();
  }
}
const names = async (client) =>
  (await client.listTools()).tools.map(({ name }) => name);

export const tests = [
  [
    "A client makes and edits a document",
    {},
    ({ server }) =>
      connected(http(server), async (client, call) => {
        assert.ok((await names(client)).includes("addActions"));
        const { resources } = await client.listResources();
        const { contents } = await client.readResource(resources[0]);
        assert.match(contents[0].text, /addActions/);

        const { documentId } = await call("createDocument", {
          documentType: "lab/sprint",
        });
        const actions = [
          {
            type: "RENAME_SPRINT",
            scope: "global",
            input: { name: "By a tool" },
          },
        ];
        await call("addActions", { documentId, actions });
        assert.equal((await server.read(documentId)).name, "By a tool");
        // The library of the filters looks up its functions by their names.
        const filter = "$.global[?length(@) == 9]";
        const { document } = await call("getDocument", { documentId, filter });
        assert.deepEqual(document.state, ["By a tool"]);
        const { code } = await call("getDocument", { documentId: "nothing" });
        assert.equal(code, "NOT_FOUND");
      }),
  ],
  [
    "A program connects through ph-rs and starts a workflow",
    {},
    ({ server }) =>
      connected(bridge(server), async (_, call) => {
        const workflowId = "tool";
        const fired = await call("fireWorkflow", { workflowId });
        assert.equal(fired.code, undefined, JSON.stringify(fired));
        const { runs } = await call("listWorkflowRuns", { workflowId });
        assert.ok(runs.length, JSON.stringify(runs));
      }),
  ],
  [
    "A tool connects a drive of a server whose own tools cannot write",
    { own: true },
    async ({ kind, server, start }) => {
      // A Worker always has a public address, so it needs no setting for this.
      const mcp = kind !== "worker" && { mcp: { allowWrites: false } };
      const office = await start({ ...OPEN, ...mcp });
      await connected(http(office), async (client, call) => {
        assert.ok(!(await names(client)).includes("createDocument"));
        const refused = await call("createDocument", {
          documentType: "lab/sprint",
        });
        assert.equal(refused.code, "FORBIDDEN");
        assert.match(
          refused.message,
          /mcp\.allowWrites or PH_MCP_ALLOW_WRITES/,
        );
      });
      // The link has to lead to this server.
      await office.publish();
      const parent = await office.drive();
      const id = await office.create({ parent });
      await office.edit(id, "From the office");
      await connected(http(server), async (_, call) => {
        const url = `${office.url}/d/${parent}`;
        const connection = await call("addRemoteDrive", { url });
        assert.equal(connection.driveId, parent, JSON.stringify(connection));
      });
      await until("the document of the other server", async () => {
        const read = server.read(id).catch(() => undefined);
        return (await read)?.name === "From the office";
      });
    },
  ],
];
