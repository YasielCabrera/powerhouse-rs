import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createHash, createHmac } from "node:crypto";
import { createInterface } from "node:readline";
import {
  AttachmentAlreadyExists,
  createRemoteAttachmentService,
  RemoteReservationStore,
} from "@powerhousedao/reactor-attachments";
import { createAttachmentClient } from "@powerhousedao/reactor-attachments/client";
import type { AttachmentHash } from "@powerhousedao/reactor";

/** A server that runs already prints this line itself. */
const running = process.argv[2];
const peer = running
  ? spawn("sh", ["-c", 'echo "$0"; read _', running], {
      stdio: ["pipe", "pipe", "inherit"],
    })
  : spawn(
      process.env.PH_ATTACHMENT_SERVER ??
        "target/debug/examples/attachment_server",
      [],
      { stdio: ["pipe", "pipe", "inherit"] },
    );
const lines = createInterface({ input: peer.stdout });
const exit = once(peer, "exit");
try {
  const ready = await Promise.race([
    once(lines, "line"),
    exit.then(() => {
      throw new Error("attachment node exited before ready");
    }),
  ]);
  const { url, id, token }: { url: string; id: string; token: string } =
    JSON.parse(ready[0]);
  const config = { remoteUrl: url, jwtHandler: async () => token };
  const remote = createRemoteAttachmentService(config);
  const reservations = new RemoteReservationStore(config);
  const bytes = Buffer.from("real Switchboard client → Rust host\n");
  const hash = createHash("sha256")
    .update(bytes)
    .digest("hex") as AttachmentHash;
  const opts = {
    fileName: "résumé 🗂.txt",
    mimeType: "text/plain",
    clientHash: hash,
    sizeBytes: bytes.length,
  };
  const initial = await remote.reserve({
    fileName: "temporary",
    mimeType: "text/plain",
  });
  assert.equal(
    (await reservations.get(initial.reservationId)).clientHash,
    null,
  );
  await reservations.delete(initial.reservationId);
  await assert.rejects(reservations.get(initial.reservationId));
  const upload = await remote.reserve(opts);
  const ref = upload.ref!;
  assert.equal(ref, "attachment://v1:" + hash);
  const target = url + "/attachments/" + hash + "?documentId=" + id;
  assert.equal((await fetch(target)).status, 404);
  async function mutate(call: string) {
    const result = await fetch(url + "/graphql", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query: "mutation { Files { " + call + " } }" }),
    });
    const value = await result.json();
    assert.equal(value.errors, undefined, JSON.stringify(value));
  }
  await mutate(
    `setDescription(documentIdOrSlug:"${id}",input:{description:"${ref}"}) { id }`,
  );
  assert.equal(
    (await fetch(target)).status,
    404,
    "untyped text must not grant",
  );
  await mutate(
    `addFile(documentIdOrSlug:"${id}",input:{name:"test",attachment:"${ref}"}) { id }`,
  );
  const pending = await remote.stat(ref, { documentId: id });
  assert.equal(pending.status, "pending");
  assert.equal(pending.fileName, opts.fileName);
  await assert.rejects(upload.send(new Blob(["short"])), /size/i);
  const result = await upload.send(new Blob([bytes]));
  assert.equal(result.hash, hash);
  const stored = await remote.stat(ref, { documentId: id });
  assert.equal(stored.status, "available");
  assert.equal(stored.fileName, opts.fileName);
  const download = await remote.get(ref, { documentId: id });
  assert.deepEqual(
    Buffer.from(await new Response(download.body).arrayBuffer()),
    bytes,
  );
  const direct = await remote.getDownloadTarget!(ref, {
    documentId: id,
    expiresIn: 20,
  });
  assert.equal(direct.kind, "presigned-get");
  const publicLink = await createAttachmentClient(remote).getShareLink({
    ref,
    documentId: id,
    expiresIn: 20,
  });
  assert.equal((await fetch(publicLink.url)).status, 200);
  const signed = new URL(direct.url);
  const expires = signed.searchParams.get("expires");
  assert.equal(
    signed.searchParams.get("signature"),
    createHmac("sha256", "example-attachment-key-for-test-only")
      .update(JSON.stringify(["attachment-download/v1", hash, id, expires]))
      .digest("base64url"),
  );
  assert.equal((await fetch(signed)).status, 200);
  signed.searchParams.set("documentId", "another");
  assert.equal((await fetch(signed)).status, 404);
  await assert.rejects(remote.reserve(opts), AttachmentAlreadyExists);
  console.log(
    "TypeScript attachment client ↔ Rust server passed (reserve, cancel, scoped access, pending, mismatch, Unicode, streamed bytes, deduplication and signed URLs)",
  );
} finally {
  peer.stdin.end("\n");
  lines.close();
  await exit;
}
