// The first sync of an empty Rust store downloads the whole drive of a
// TypeScript server, although that server answers before it has looked for the
// operations of the new channel.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { rust } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";

const DOCUMENTS = 60;
const ts = await startServer();
// A server with many documents needs longer to find each part of a channel.
const index = ts.syncManager.operationIndex;
const find = index.find.bind(index);
index.find = async (...asked) => {
  await delay(200);
  return find(...asked);
};
const clients = [];
try {
  const ids = [];
  for (let n = 0; n < DOCUMENTS; n++)
    ids.push((await ts.create("lab/sprint")).header.id);
  for (let n = 0; n < 3; n++) {
    const client = await rust();
    clients.push(client);
    const peer = { id: "first-" + n, url: ts.url, drive: ts.driveId };
    await client.call("sync", { peer, limit: 24 });
    for (const id of ids) assert((await client.get(id)).state, "no " + id);
  }
} finally {
  for (const client of clients) await client.close();
  await ts.close();
}
console.log("The first sync from a TypeScript server downloads the drive.");
process.exit(0);
