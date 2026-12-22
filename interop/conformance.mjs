// Original TypeScript Reactor as a JSONL test driver. Only the remote transport
// is scripted. Storage, request channel, signature checks and reducer are real.
import assert from "node:assert/strict";
import { once } from "node:events";
import { readFileSync, writeFileSync, existsSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { PGlite } from "@electric-sql/pglite";
import {
  ReactorBuilder,
  ReactorClientBuilder,
  DriveCollectionId,
  ChannelScheme,
  verifyActionSignature,
  ReactorEventTypes,
} from "@powerhousedao/reactor";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { hashDocumentStateForScope, ConsoleLogger } from "document-model";
import { labDrive } from "./drive.ts";
import { ReferenceLedger } from "./reference-ledger.ts";

console.log = console.info = console.debug = console.error;
const revision = JSON.parse(
  readFileSync(
    new URL(
      "../node_modules/@powerhousedao/reactor/package.json",
      import.meta.url,
    ),
  ),
).version;
const store = process.env.PH_CASE_STORE;
const remote = "fixture";
const wire = { polls: [], pushed: 0, pending: null };
const refusals = [];
let fatal;
let peer;
let documentId;
let server;
let manifest;

async function mount(resume) {
  const addressFile = join(store, "port");
  assert.equal(existsSync(addressFile), resume, "store does not match command");
  server = createServer(async (request, response) => {
    try {
      let body = "";
      for await (const chunk of request) body += chunk;
      const { query, variables } = JSON.parse(body);
      let data;
      if (query.includes("touchChannel(")) {
        assert.equal(variables.input.id, "p1");
        manifest = variables.input.manifest;
        assert.ok(manifest?.revision, "missing manifest");
        data = { touchChannel: { success: true, ackOrdinal: 0, manifest } };
      } else if (query.includes("pollSyncEnvelopes(")) {
        wire.polls.push(variables);
        const page = wire.pending;
        wire.pending = null;
        data = {
          pollSyncEnvelopes: {
            envelopes: [],
            hasMore: false,
            ackOrdinal: 0,
            deadLetters: [],
            ...page,
            manifestRevision: manifest.revision,
            peerManifestRevision: variables.manifestRevision,
          },
        };
      } else if (query.includes("pushSyncEnvelopes(")) {
        wire.pushed += variables.envelopes.flatMap(
          (e) => e.operations ?? [],
        ).length;
        throw Error("fixture peer saw an unexpected write");
      } else throw Error("unexpected GraphQL operation");
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ data }));
    } catch (error) {
      fatal = error;
      response.writeHead(500).end();
    }
  });
  server.listen(resume ? Number(readFileSync(addressFile)) : 0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address();
  if (!resume) writeFileSync(addressFile, String(port), { flag: "wx" });
  return "http://127.0.0.1:" + port + "/graphql/r";
}

async function waitFor(fn, description) {
  const deadline = Date.now() + 10000;
  do {
    if (fatal) throw fatal;
    const result = await fn();
    if (result) return result;
    await delay(25);
  } while (Date.now() < deadline);
  const detail = await inspector()
    .inspectRemote(remote)
    .catch(() => undefined);
  throw Error(
    "timeout waiting for " +
      description +
      " " +
      JSON.stringify({ last: wire.polls.at(-1), detail }),
  );
}
const inspector = () => peer.reactorModule.syncModule.syncInspector;

async function open(req) {
  assert.equal(req.case, "ledger-01");
  assert.equal(req.seed, 7);
  assert.deepEqual(
    JSON.parse(JSON.stringify(ReferenceLedger.definition)),
    req.definition,
  );
  documentId = req.documentId;
  const resume = req.op === "resume";
  const url = await mount(resume);
  const logger = new ConsoleLogger(["fixture"]);
  logger.level = "warn";
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const signer = new RenownCryptoSigner(keys, "Fixture", {
    address: "0xabc",
    networkId: "eip155",
    chainId: 1,
  });
  const builder = new ReactorBuilder()
    .withLogger(logger)
    .withChannelScheme(ChannelScheme.CONNECT)
    .withDocumentModelSources([labDrive, ReferenceLedger])
    .withDriveContainerTypes(["lab/drive"])
    .withExecutorConfig({ signatureVerification: "enforce" })
    .withGroupCommitPGlite({
      pg: new PGlite(join(store, "pg")),
      onUnrecoverable: (cause) => {
        fatal = cause;
      },
    });
  peer = await new ReactorClientBuilder()
    .withReactorBuilder(builder)
    .withSigner(signer)
    .buildModule();
  peer.reactorModule.eventBus.subscribe(
    ReactorEventTypes.SIGNATURE_REFUSED,
    (_, event) => {
      if (event.enforced) refusals.push(event);
    },
  );
  if (!resume) {
    await peer.reactorModule.syncModule.syncManager.add(
      remote,
      DriveCollectionId.forDrive("contract"),
      {
        type: "gql",
        parameters: { url, pollIntervalMs: 40, retryBaseDelayMs: 100 },
      },
      { documentId: [documentId], scope: [], branch: "main" },
      {},
      "p1",
    );
  }
  await waitFor(() => wire.polls.length, "initial poll");
  return {
    implementation: "@powerhousedao/reactor",
    revision,
    backend: "PGlite",
    runtime: "typescript",
    signaturePolicy: "enforce",
    store: req.store,
  };
}

async function deliver({ page }) {
  const signatureChecks = [];
  const target = { documentId, branch: "main", policy: "v2-required" };
  for (const row of page.envelopes.flatMap((e) => e.operations)) {
    const op = structuredClone(row.operation);
    const signer = op.action.context.signer;
    signer.signatures = signer.signatures.map((s) => s.split(", "));
    signatureChecks.push(
      (await verifyActionSignature(op.action, target, "load", op)).ok,
    );
  }
  const before = wire.polls.length;
  refusals.length = 0;
  wire.pending = page;
  const latest = Math.max(
    ...page.envelopes.flatMap((e) =>
      e.operations.map((r) => r.context.ordinal),
    ),
  );
  const outcome = await waitFor(async () => {
    if (wire.pending || wire.polls.length < before + 2) return;
    const inspection = await inspector().inspectRemote(remote);
    const failed = await inspector().listDeadLetters(remote);
    if (failed.results.length) return failed.results[0];
    if (
      inspection.mailboxDepths.inbox === 0 &&
      inspection.inboxCursor.cursorOrdinal >= latest &&
      wire.polls.at(-1).outboxAck >= latest
    )
      return "ok";
  }, "delivery outcome");
  if (refusals.length) {
    const { code, path, actionId } = refusals[0];
    return {
      signatureChecks,
      validation: "rejected",
      errorClass: "InvalidSignatureError",
      route: "SIGNATURE_REFUSED",
      code,
      path,
      actionId,
    };
  }
  if (outcome === "ok") return { signatureChecks, validation: "accepted" };
  return {
    signatureChecks,
    validation: "rejected",
    errorClass: outcome.errorType,
    route: "dead letter",
    reason: outcome.error,
  };
}
async function observe() {
  const before = wire.polls.length;
  await waitFor(() => wire.polls.length > before, "observation poll");
  const info = await inspector().inspectRemote(remote);
  const poll = wire.polls.at(-1);
  assert.equal(
    info.inboxCursor.cursorOrdinal,
    poll.outboxAck,
    "persisted inbox vs outgoing poll",
  );
  const history = [];
  let doc;
  try {
    doc = await peer.read.get(documentId);
  } catch (err) {
    if (!/not found|does not exist/i.test(String(err))) throw err;
  }
  let invalidEffect = false;
  if (doc) {
    const operations =
      await peer.reactorModule.reactor.getOperations(documentId);
    for (const op of [
      ...operations.document.results,
      ...(operations.global?.results ?? []),
    ]) {
      if (
        op.action.type === "ADD_ENTRY" &&
        op.action.input.points === 3 &&
        !op.error &&
        !op.deniedReason
      )
        invalidEffect = true;
      history.push({
        type: op.action.type,
        operationId: op.id,
        actionId: op.action.id,
        scope: op.action.scope,
        index: op.index,
        error: op.error ?? null,
        deniedReason: op.deniedReason ?? null,
      });
    }
  }
  return {
    state: doc?.state.global ?? null,
    hash: doc ? hashDocumentStateForScope(doc) : null,
    history,
    received: poll.outboxAck,
    seen: poll.outboxLatest,
    acked: info.outboxCursor.cursorOrdinal,
    pending: info.mailboxDepths.outbox,
    pushed: wire.pushed,
    refused: (await inspector().listDeadLetters(remote)).results.length,
    invalidEffect,
  };
}
async function handle(req) {
  if (fatal) throw fatal;
  if (req.op === "reset" || req.op === "resume") return open(req);
  if (req.op === "deliver") return deliver(req);
  if (req.op === "observe") return observe();
  throw Error("unknown controller operation");
}
try {
  for await (const line of createInterface({
    input: process.stdin,
    terminal: false,
  })) {
    const req = JSON.parse(line);
    try {
      process.stdout.write(
        JSON.stringify({ step: req.step, ...(await handle(req)) }) + "\n",
      );
    } catch (err) {
      process.stdout.write(
        JSON.stringify({ step: req.step, driverError: err.stack }) + "\n",
      );
      process.exitCode = 1;
      break;
    }
  }
} finally {
  if (peer) {
    const module = peer.reactorModule;
    await module.syncModule.syncManager.shutdown().completed;
    await module.shutdown();
    await module.groupCommitStorage?.close();
  }
  server?.close();
  if (fatal) throw fatal;
}
