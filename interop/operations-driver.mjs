// The TypeScript driver for the `operations` profile of the contract kit. A
// real Reactor signs, stores and replays every operation. It never reads the
// expected results.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { PGlite } from "@electric-sql/pglite";
import {
  ChannelScheme,
  REACTOR_SCHEMA,
  ReactorBuilder,
  ReactorClientBuilder,
  ReactorEventTypes,
} from "@powerhousedao/reactor";
import {
  DriveNodeView,
  NodeProcessor,
  reactorDriveDocumentModelModule,
} from "@powerhousedao/reactor-drive";
import { driveDocumentModelModule } from "@powerhousedao/shared/document-drive";
import {
  deriveOperationId,
  signActionV2,
} from "@powerhousedao/shared/document-model";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { ConsoleLogger } from "document-model";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { Reducers } from "./reducers.ts";
import { ReferenceLedger } from "./reference-ledger.ts";
import { Sprint } from "./sprint.ts";

console.log = console.info = console.debug = console.error;
const models = [
  Reducers,
  ReferenceLedger,
  Sprint,
  driveDocumentModelModule,
  reactorDriveDocumentModelModule,
];
const plain = (value) => JSON.parse(JSON.stringify(value));

async function start() {
  const logger = new ConsoleLogger(["contract"]);
  logger.level = "error";
  // A refused operation is an expected observation, not a problem to report.
  logger.error = () => {};
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const db = new Kysely({ dialect: new PGliteDialect(new PGlite()) });
  const nodes = new DriveNodeView(db.withSchema(REACTOR_SCHEMA));
  const builder = new ReactorBuilder()
    .withLogger(logger)
    .withChannelScheme(ChannelScheme.CONNECT)
    .withDriveContainerTypes([
      "powerhouse/reactor-drive",
      "powerhouse/document-drive",
    ])
    .withExecutorConfig({ signatureVerification: "enforce" })
    .withDocumentModelSources(models)
    .withKysely(db)
    .withReadModelFactory(
      async ({
        operationIndex,
        writeCache,
        processorManagerConsistencyTracker,
      }) => {
        const processor = new NodeProcessor(
          db,
          REACTOR_SCHEMA,
          operationIndex,
          writeCache,
          processorManagerConsistencyTracker,
        );
        await processor.init();
        return processor;
      },
    );
  const peer = await new ReactorClientBuilder()
    .withReactorBuilder(builder)
    .withDriveNodeSource(nodes)
    .withSigner(
      new RenownCryptoSigner(keys, "Contract", {
        address: "0xabc",
        networkId: "eip155",
        chainId: 1,
      }),
    )
    .buildModule();
  const { reactor, eventBus, syncModule } = peer.reactorModule;
  const refusals = [];
  eventBus.subscribe(ReactorEventTypes.SIGNATURE_REFUSED, (_, event) => {
    refusals.push(event);
  });
  /** Run a job to its end. Return why it was refused, or null. */
  async function settle(job) {
    refusals.length = 0;
    job = await job;
    while (!["READ_READY", "FAILED"].includes(job.status)) {
      await delay(2);
      job = await reactor.getJobStatus(job.id);
    }
    if (refusals.length) return refusals[0].code;
    if (job.status !== "FAILED") return null;
    const { name, message } = job.error;
    if (/BigInt/.test(message)) return "NOT_JSON";
    if (/Excessive reshuffle/i.test(name + message))
      return "EXCESSIVE_RESHUFFLE";
    throw Error(name + ": " + message);
  }
  const rows = async (id) =>
    Object.fromEntries(
      Object.entries(await reactor.getOperations(id)).map(([scope, page]) => {
        assert(!page.nextCursor, "an incomplete page");
        return [scope, page.results];
      }),
    );
  /** Sign an action as its author does before a peer gets it. */
  async function sign(action, documentId) {
    const signer = {
      user: { address: "0xabc", networkId: "eip155", chainId: 1 },
      app: { name: "Contract", key: keys.did },
    };
    const signature = await signActionV2({
      action,
      target: { documentId, branch: "main" },
      signer,
      sign: (message) => keys.sign(message),
      previousStateHash: "",
    });
    return {
      ...action,
      context: { signer: { ...signer, signatures: [signature] } },
    };
  }
  return {
    ...peer,
    sign,
    settle,
    rows,
    reactor,
    listing: (id) => nodes.listAll(id),
    async close() {
      await syncModule.syncManager.shutdown().completed;
      await peer.reactorModule.shutdown();
    },
  };
}

let peer, id, clock, began;

/** The last stored form of an operation, as every peer compares it. */
const row = ({ action, error, hash }) => ({
  type: action.type,
  error: error || null,
  // The document scope has no state of a model to hash.
  hash: action.scope === "document" ? null : hash,
});
async function outcome(refused, scope, actionId) {
  if (refused) return { refused, error: null, hash: null };
  const stored = (await peer.rows(id))[scope].findLast(
    (operation) => operation.action.id === actionId,
  );
  const { error, hash } = row(stored);
  return { refused, error, hash };
}
async function state(from = peer) {
  const { global, local } = plain((await from.read.get(id)).state);
  return { global, local };
}
/** The operations that count, in their order. A `skip` replaces earlier ones. */
async function history(from = peer) {
  const stored = await from.rows(id);
  const result = {};
  for (const scope of ["document", "global", "local"]) {
    const kept = [];
    for (const operation of (stored[scope] ?? []).toReversed()) {
      const next = kept.at(-1);
      if (next && operation.index >= next.index - next.skip) continue;
      kept.push(operation);
    }
    result[scope] = kept.toReversed().map(row);
  }
  return result;
}
/** A row of a peer. The receiver works out its position and its result. */
const received = (documentId, action) => ({
  id: deriveOperationId(documentId, action.scope, "main", action.id),
  index: 0,
  skip: 0,
  hash: "",
  timestampUtcMs: action.timestampUtcMs,
  action,
});
const expand = (operation) => {
  const copy = structuredClone(operation);
  const signer = copy.action.context?.signer;
  if (signer) signer.signatures = signer.signatures.map((s) => s.split(", "));
  return copy;
};

async function handle(request) {
  peer ??= await start();
  switch (request.op) {
    case "open": {
      const created = await (
        await peer.write.createEmpty(request.documentType)
      ).document();
      assert.equal(created.state.document.version, request.version);
      id = created.header.id;
      began = clock = Date.now();
      return { ...(await state()) };
    }
    case "execute":
    case "receive": {
      const actions = request.actions.map(({ offset, ...action }) => {
        // Two equal times would be sorted by the random ID.
        clock = Math.max(clock + 1, Date.now());
        const time = offset === undefined ? clock : began + offset;
        const timestampUtcMs = new Date(time).toISOString();
        return { ...action, id: randomUUID(), timestampUtcMs };
      });
      const last = actions.at(-1);
      while (Date.now() <= clock) await delay(1);
      const signed = [];
      for (const action of actions) signed.push(await peer.sign(action, id));
      const refused = await peer.settle(
        request.op === "execute"
          ? peer.reactor.execute(id, "main", signed)
          : peer.reactor.load(
              id,
              "main",
              signed.map((action) => received(id, action)),
            ),
      );
      return outcome(refused, last.scope, last.id);
    }
    case "submit":
    case "load": {
      const operation = expand(request.operation);
      const { action } = operation;
      const target = action.input.documentId ?? request.documentId;
      id = request.documentId;
      const refused = await peer.settle(
        request.op === "load"
          ? peer.reactor.load(target, "main", [operation])
          : peer.reactor.execute(target, "main", [action]),
      );
      return outcome(refused, action.scope, action.id);
    }
    case "state":
      return state();
    case "history":
      return history();
    case "listing":
      return plain(await peer.listing(id)).map(
        ({ id, name, kind, parentFolder }) => ({
          id,
          name,
          kind,
          parentFolder,
        }),
      );
    case "replicate": {
      const other = await start();
      try {
        for (const operations of Object.values(await peer.rows(id)))
          for (let at = 0; at < operations.length; at += 50)
            assert.equal(
              await other.settle(
                other.reactor.load(id, "main", operations.slice(at, at + 50)),
              ),
              null,
            );
        return { state: await state(other), history: await history(other) };
      } finally {
        await other.close();
      }
    }
    default:
      throw Error("Unknown command");
  }
}
for await (const line of createInterface({ input: process.stdin })) {
  const { step, ...request } = JSON.parse(line);
  let reply;
  try {
    reply = { step, value: await handle(request) };
  } catch (error) {
    reply = { step, driverError: String(error?.stack ?? error) };
  }
  process.stdout.write(JSON.stringify(reply) + "\n");
}
await peer?.close();
