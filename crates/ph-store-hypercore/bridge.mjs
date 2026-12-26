// Use the actual reference operation writer, including reference indexes,
// under the same Hyperbee batch as the Rust job, cursor and projection rows.
import { createInterface } from "node:readline";
import { once } from "node:events";
import {
  StorageManager,
  HypercoreOperationStore,
  ORDINAL_COUNTER_KEY,
  duplicateKey,
} from "@powerhousedao/reactor-hypercore";

const manager = new StorageManager(process.argv[1]);
const write = async (value) => {
  if (!process.stdout.write(JSON.stringify(value) + "\n"))
    await once(process.stdout, "drain");
};
const root = "_ph/v1/";
const control = "_ph/journal";
const empty = { position: "0", head: "0", ordinal: 0, version: 1 };
const segment = (value) => Buffer.from(value, "utf8").toString("base64url");
const eventKey = (value) => root + "e/" + value.padStart(20, "0");
function range(prefix, after) {
  return {
    ...(after ? { gt: after } : { gte: prefix }),
    lt: prefix + "\uffff",
  };
}
async function head(bee) {
  const state = (await bee.get(control))?.value ?? empty;
  const ordinal = (await bee.get(ORDINAL_COUNTER_KEY))?.value ?? 0;
  if (state.ordinal !== ordinal)
    throw Error(
      "operation log has external writes, import it into a separate store",
    );
  if (state.version !== 1) throw Error("unsupported Hyperbee journal version");
  return state;
}

async function load(bee) {
  const state = await head(bee);
  await write({ data: state });
  for await (const row of bee.createReadStream(range(root))) {
    const kind = row.key.slice(root.length, root.length + 1);
    if (!["e", "r", "p"].includes(kind))
      throw Error("unsupported journal entry");
    await write({ kind, data: row.value });
  }
  await write({ end: true });
}

function stagedOperations(batch) {
  const get = (key) => batch.get(key);
  const put = (key, value) => batch.put(key, value);
  return new HypercoreOperationStore({
    get,
    batch: () => ({ put, flush: async () => {} }),
  });
}

async function append(store, id, model, branch, scope, op) {
  if (
    !model ||
    !op ||
    !id ||
    [id, scope, branch].some((key) => key.includes("/"))
  )
    throw Error("invalid Hypercore operation");
  // The TS store contains tuples. GraphQL carries comma-space strings.
  const signer = op.action.context?.signer;
  if (signer?.signatures)
    signer.signatures = signer.signatures.map((value) => {
      const tuple = Array.isArray(value) ? value : value.split(", ");
      if (tuple.length !== 5) throw Error("invalid operation signature tuple");
      return tuple;
    });
  await store.apply(id, model, scope, branch, op.index, (txn) =>
    txn.addOperations(op),
  );
}

async function purge(bee, batch, store, id, proof) {
  // A new view contains only the marker. Hypercore's physical historical
  // blocks are append-only and cannot be used for physical erasure.
  const marker = proof?.marker;
  if (
    marker?.action?.type !== "PURGE_DOCUMENT" ||
    marker.action.input.documentId !== id
  )
    throw Error("missing purge marker");
  for (const prefix of ["_meta/head/", "op/", "ref/"]) {
    for await (const row of bee.createReadStream(range(prefix + id + "/"))) {
      if (prefix === "op/")
        await batch.del(
          duplicateKey(row.value.id, row.value.index, row.value.skip),
        );
      await batch.del(row.key);
    }
  }
  for await (const row of bee.createReadStream(range("ord/"))) {
    if (row.value.documentId === id) await batch.del(row.key);
  }
  for await (const row of bee.createReadStream(range(root + "e/"))) {
    if (row.value[1] === id) await batch.del(row.key);
  }
  await batch.put(root + "p/" + segment(id), id);
  await append(
    store,
    id,
    marker.action.input.documentType,
    "main",
    "document",
    marker,
  );
}

async function persist(bee, { position, delta }) {
  const batch = bee.batch();
  try {
    const old = await head(batch);
    if (old.position !== position) throw Error("journal owner was superseded");
    const operations = stagedOperations(batch);
    const markers = new Map();
    for (const record of delta.records) {
      const [namespace, key, body] = record;
      if (namespace === "reactor.purged")
        markers.set(key, JSON.parse(body).value);
      await batch.put(
        root + "r/" + segment(namespace) + "/" + segment(key),
        record,
      );
    }
    for (const [namespace, key] of delta.forgotten)
      await batch.del(root + "r/" + segment(namespace) + "/" + segment(key));
    for (const row of delta.events) {
      const [ordinal, id, body] = row;
      const { stream, payload } = JSON.parse(body);
      await append(
        operations,
        id,
        payload.documentType,
        stream.branch,
        stream.scope,
        payload.operation,
      );
      await batch.put(eventKey(ordinal), row);
    }
    for (const id of delta.purged)
      await purge(bee, batch, operations, id, markers.get(id));
    const next = (BigInt(position) + 1n).toString();
    const ordinal = (await batch.get(ORDINAL_COUNTER_KEY))?.value ?? 0;
    await batch.put(control, {
      position: next,
      version: 1,
      head: delta.head,
      ordinal,
    });
    if (
      delta.validUntil !== null &&
      BigInt(delta.validUntil) <= BigInt(Date.now())
    )
      throw Error("writer lease expired");
    await batch.flush();
    return next;
  } finally {
    await batch.close();
  }
}

async function main() {
  await manager.open();
  const bee = manager.getBee();
  const operations = new HypercoreOperationStore(bee);
  const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of lines) {
    const request = JSON.parse(line);
    switch (request.method) {
      case "load":
        await load(bee);
        break;
      case "persist":
        await write({ data: await persist(bee, request) });
        break;
      case "operations": {
        const page = await operations.getSinceId(request.after, {
          limit: request.limit,
        });
        await write({
          data: { rows: page.results, more: page.nextCursor !== undefined },
        });
        break;
      }
      case "close":
        lines.close();
        return;
      default:
        throw Error("invalid journal method");
    }
  }
}
try {
  await main();
} catch (e) {
  await write({
    error: String(e?.message ?? "Hypercore failed").slice(0, 256),
  });
  process.exitCode = 1;
} finally {
  await manager.close();
}
