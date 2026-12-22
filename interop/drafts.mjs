// A PHDocument produced before its first write is portable between clients.
import assert from "node:assert/strict";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { startServer } from "./server.ts";
import { rust, equivalent, until } from "./mesh-peer.mjs";

async function create(peer, doc, parent) {
  const reply = await fetch(peer.url, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: `mutation Store($doc:JSONObject!, $parent:String) {
        createDocument(document:$doc,parentIdOrSlug:$parent){id name slug state}
      }`,
      variables: { doc, parent },
    }),
    signal: AbortSignal.timeout(10000),
  });
  return reply.json();
}

const rs = await rust("--lab");
let ts;
try {
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  ts = await startServer([], undefined, {
    keys,
    address: "0x0000000000000000000000000000000000000011",
    token: async () => undefined,
    trusted: { address: rs.address, key: rs.did },
  });
  const type = "lab/sprint";
  const options = { name: "weekly", initialState: { global: { goal: "Go" } } };
  const fromTs = await ts.read.newDocument(type, options);
  const fromRs = await rs.call("draft", { type, ...options });
  const rsDrive = await rs.create("lab/drive", "Drive");
  const first = structuredClone(fromTs);
  first.operations.document[0].action.context = {
    signer: { app: { key: rs.did } },
  };
  assert.ok((await create(rs, first, rsDrive)).errors?.length);
  assert.equal(await rs.get(first.header.id), null);
  for (const [peer, outgoing, drive, channel] of [
    [ts, fromRs, ts.driveId, "to-typescript"],
    [rs, fromTs, rsDrive, "to-rust"],
  ]) {
    // A draft can be edited between newDocument() and create().
    const doc = structuredClone(outgoing);
    const id = doc.header.id;
    doc.header.name = "Weekly " + channel;
    doc.header.slug = "weekly-" + channel;
    const response = await create(peer, doc, drive);
    assert.equal(response.errors, undefined, JSON.stringify(response.errors));
    const saved = response.data.createDocument;
    assert.equal(saved.id, id);
    assert.equal(saved.name, doc.header.name);
    assert.equal(saved.slug, doc.header.slug);
    assert.deepEqual(saved.state.global, doc.state.global);
    assert.ok((await create(peer, doc, drive)).errors?.length, "duplicate id");
    await until(async () => {
      await rs.sync(channel, ts, drive);
      await equivalent(ts, rs, id);
    }, channel);
    console.log(
      channel,
      "preserves draft identity, editable header, initial state, signed history and drive membership",
    );
  }
} finally {
  await Promise.all([rs.close(), ts?.close()]);
}
