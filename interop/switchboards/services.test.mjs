// Analytics, privacy and the AI gateway.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { globSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { createServer } from "node:http";
import { until } from "../target.mjs";
import { SECRETS, settings } from "./settings.mjs";

const KEY = "sk-or-v1-0123456789abcdef";
/** The first piece of an answer. The other one is a long one of its own. */
const PIECES = ["data: first\n\n", `data: ${"x".repeat(70_000)}\n\n`];

/** A false AI service. The second piece of its answer waits for `release`. */
async function provider() {
  const seen = [];
  let release;
  const released = new Promise((done) => (release = done));
  const server = createServer(
    { keepAliveTimeout: 0 },
    async (request, answer) => {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      const known = request.headers.authorization === `Bearer ${KEY}`;
      if (request.url !== "/chat/completions")
        return answer.writeHead(known ? 200 : 401).end("{}");
      seen.push({ known, body: JSON.parse(Buffer.concat(chunks)) });
      answer.writeHead(200, { "content-type": "text/event-stream" });
      answer.write(PIECES[0]);
      await released;
      answer.end(PIECES[1]);
    },
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    seen,
    release,
    close() {
      release();
      server.closeAllConnections();
      server.close();
    },
  };
}

const DELETE = `mutation ($id: String!) { deleteDocument(identifier: $id) }`;
const REQUEST = `requestId status recoverableUntil
  items { documentId status lastError updatedAt }`;

export const tests = [
  [
    "Analytics count the documents",
    {},
    async ({ server }) => {
      const count = async () => {
        const { analytics } = await server.query(`{ analytics {
          series(filter: { start: "2020-01-01", end: "2100-01-01",
            metrics: ["Count"], dimensions: [{ name: "model",
              select: "lab/points-ledger", lod: 1 }] }) { rows { value } }
        } }`);
        return analytics.series[0]?.rows[0]?.value ?? 0;
      };
      const before = await count();
      // No other test makes a document of this type.
      await server.query(
        `mutation { createEmptyDocument(documentType: "lab/points-ledger") { id } }`,
      );
      await until("the document counts", async () => (await count()) > before);
      assert.equal(await count(), before + 1);
      const refused = await server.ask("{ analytics { metrics } }", undefined, {
        headers: { authorization: undefined },
      });
      assert(refused.errors, "only for an administrator");
    },
  ],
  [
    "An erasure removes a document, its history and its file",
    {
      own: true,
      not: "fleet",
      because: "The start is also refused with `privacy`",
      one: "The settings `privacy`, `authorization.ownerClaim`",
    },
    async ({ kind, server }) => {
      const data = Buffer.from(`A file of ${Math.random()}`);
      const hash = createHash("sha256").update(data).digest("hex");
      const reserved = await server.fetch("/attachments/reservations", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ fileName: "a.txt", mimeType: "text/plain" }),
      });
      const { reservationId } = await reserved.json();
      const path = `/attachments/reservations/${reservationId}`;
      await server.fetch(path, { method: "PUT", body: data });
      const made = await server.query(`mutation { Files {
        createDocument(name: "Private") { id }
      } }`);
      const { id } = made.Files.createDocument;
      await server.query(`mutation { Files { addFile(
        documentIdOrSlug: "${id}",
        input: { name: "a", attachment: "attachment://v1:${hash}" }
      ) { id } } }`);
      const holds = (entry) => {
        try {
          return readFileSync(join(entry.parentPath, entry.name)).equals(data);
        } catch (error) {
          // Another test uploads at the same time, and its file left the
          // folder `staging` after the list. This file must not stay there.
          if (error.code === "ENOENT") return false;
          throw error;
        }
      };
      const files = () =>
        globSync("**/{attachments,objects,blobs}/**", {
          cwd: server.disk,
          withFileTypes: true,
        }).filter((entry) => entry.isFile() && holds(entry));
      assert.equal(files().length, 1);

      const { address } = server.people.first;
      const ask = (query, variables, init) =>
        server.query(query, variables, { path: "/graphql/privacy", ...init });
      /** What the server holds about the owner and this document. */
      const disclose = async () => {
        const { disclose } = await ask(
          `query ($address: String!) { disclose(identifier: $address) {
            permissions { documentId } notCovered
          } }`,
          { address },
        );
        assert(disclose.notCovered.length);
        return disclose.permissions.filter((row) => row.documentId === id);
      };
      assert((await disclose()).length, "the owner of the document");
      const erase = `mutation ($ids: [ID!]!) {
        requestErasure(ids: $ids) { ${REQUEST} }
      }`;
      await server.query(DELETE, { id });
      const began = Date.now();
      const { requestErasure } = await ask(erase, { ids: [id] });
      assert.equal(requestErasure.recoverableUntil, null);
      let request;
      await until("the erasure is complete", async () => {
        const answer = await ask(
          `query ($id: ID!) { erasureRequest(requestId: $id) { ${REQUEST} } }`,
          { id: requestErasure.requestId },
        );
        request = answer.erasureRequest;
        return request.status === "complete";
      });
      assert.deepEqual(
        request.items.map(({ documentId, status }) => [documentId, status]),
        [[id, "erased"]],
      );
      if (kind === "native") assert.equal(request.recoverableUntil, null);
      else {
        // The platform keeps old moments of the database, but not of the files.
        const days =
          (Date.parse(request.recoverableUntil) - began) / 86_400_000;
        assert(days >= 30 && days < 30.1, `${days} days`);
        await until("the file is gone", () => files().length === 0);
      }
      // A document that is only deleted still has its history.
      const { errors } = await server.ask(
        `query ($id: String!) {
          documentOperations(filter: { documentId: $id }) { items { index } }
        }`,
        { id },
      );
      assert.equal(errors[0].extensions.code, "NOT_FOUND");
      assert.deepEqual(await disclose(), []);
    },
  ],
  [
    "An AI answer arrives in pieces, with the demo key of a secret",
    { own: true },
    async ({ kind, start }) => {
      const service = await provider();
      try {
        const ai = {
          upstreamUrl: service.url,
          defaultModel: "test/model",
          demoKeyEnv: "DEMO_KEY",
        };
        const { authorization, node } = settings(kind);
        const server = await start(
          { authorization, node, ai },
          { secrets: { ...SECRETS, DEMO_KEY: KEY } },
        );
        const path = "/api/@powerhousedao/switchboard/ai/";
        const anonymous = { headers: { authorization: undefined } };
        const refused = await server.fetch(path + "status", anonymous);
        assert.equal(refused.status, 401);
        const status = await server.json(path + "status");
        assert.deepEqual(
          [status.configured, status.demoKeyAvailable],
          [false, true],
        );
        const taken = await server.json(path + "key/demo", { method: "PUT" });
        assert(taken.configured);
        assert(!JSON.stringify(taken).includes(KEY));

        const answer = await server.fetch(path + "v1/chat/completions", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ messages: [], stream: true }),
        });
        assert.equal(answer.status, 200);
        const reader = answer.body.pipeThrough(new TextDecoderStream());
        let text = "";
        for await (const piece of reader) {
          text += piece;
          // The service sends the rest only after the client has this.
          if (text === PIECES[0]) service.release();
        }
        assert.equal(text, PIECES.join(""));
        assert.equal(service.seen.length, 1);
        assert(service.seen[0].known, "the key goes to the service");
        assert.equal(service.seen[0].body.model, "test/model");
      } finally {
        service.close();
      }
    },
  ],
];
