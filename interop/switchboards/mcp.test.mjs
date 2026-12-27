// The MCP tools.
import assert from "node:assert/strict";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

export const tests = [
  [
    "A client makes and edits a document",
    { only: "native", because: "mcp" },
    async ({ server }) => {
      const client = new Client({ name: "Test", version: "1.0.0" });
      const { headers } = server;
      const address = new URL(server.url + "/mcp");
      await client.connect(
        new StreamableHTTPClientTransport(address, {
          requestInit: { headers },
        }),
      );
      const call = async (name, args) => {
        const result = await client.callTool({ name, arguments: args });
        return result.isError
          ? result._meta.error.code
          : result.structuredContent;
      };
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
      assert.equal(
        await call("getDocument", { documentId: "nothing" }),
        "NOT_FOUND",
      );
      await client.close();
    },
  ],
];
