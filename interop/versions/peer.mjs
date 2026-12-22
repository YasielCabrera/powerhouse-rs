// This entry runs in a separate process with one locked TS dependency tree.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { startServer, startConnect } from "../server.ts";
import { snapshot } from "../mesh-peer.mjs";
import { Sprint } from "../sprint.ts";
const revision = process.argv[2];
for (const name of [
  "@powerhousedao/reactor",
  "@powerhousedao/reactor-api",
  "document-model",
  "@powerhousedao/shared",
  "@renown/sdk",
]) {
  const path = new URL(
    "../../node_modules/" + name + "/package.json",
    import.meta.url,
  );
  assert.equal(JSON.parse(readFileSync(path, "utf8")).version, revision, name);
}
let peer;
async function call({ method, url, drive, id, value }) {
  switch (method) {
    case "hub": {
      peer = await startServer();
      const doc = await peer.create("lab/sprint");
      return {
        revision,
        url: peer.url,
        drive: peer.driveId,
        id: doc.header.id,
      };
    }
    case "connect": {
      peer = await startConnect(url, drive);
      return { revision };
    }
    case "read":
      return snapshot(peer, id);
    case "append": {
      const handle = await peer.write.execute(id, "main", [
        Sprint.actions.addTask({ id: value, title: "Edit " + value }),
      ]);
      await handle.readable;
      return snapshot(peer, id);
    }
    case "close":
      await peer?.close();
      peer = null;
      return true;
    default:
      throw Error("Unknown peer command");
  }
}
process.on("message", async (msg) => {
  try {
    process.send({ seq: msg.seq, result: await call(msg) });
  } catch (error) {
    process.send({ seq: msg.seq, error: String(error.message) });
  } finally {
    if (msg.method === "close") process.disconnect();
  }
});
process.on("disconnect", async () => {
  if (peer) await peer.close();
});
