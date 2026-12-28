import init, {
  WorkerReactor,
} from "../../../target/browser/ph_connect_worker.js";
import { ReactorHost } from "../js/host.mjs";
import { ProfilePorts } from "../js/profile.mjs";
import { renownWallet, signerCredentials } from "../js/renown.mjs";
import { Sprint } from "../../../interop/sprint.ts";
import { Reducers } from "../../../interop/reducers.ts";
import { Sprint as EditedSprint } from "./edited-sprint.ts";
import { Album } from "./files-model.ts";
import { labDrive } from "../../../interop/drive.ts";
import { processorFactory } from "../../../interop/connect-processor.ts";
import { goalsFactory } from "../../../interop/connect-relational.ts";
import { loadRustModels } from "../../ph-model-wasm/js/model.mjs";

const ready = init();
const { searchParams } = new URL(location.href);
const namespace = searchParams.get("namespace") ?? "test";
const approval = Promise.withResolvers();
// As in a site with `rustRenown`.
const team = namespace.startsWith("team-");
// Each account has a store of its own.
const partitioned = namespace.startsWith("accounts-");
const authority = new URL("/graphql/renown", location.href).href;
const host = new ReactorHost({
  WorkerReactor,
  profiles: "onconnect" in self ? new ProfilePorts() : undefined,
  namespace,
  allowLocalPeer: ({ peerId, channelName }) =>
    namespace.startsWith("broker-") &&
    peerId === "reference" &&
    ["local", "raw"].includes(channelName),
  portInterval: 100,
  localAttachments: namespace.startsWith("broker-"),
  packages: (searchParams.get("packages") ?? "sprint")
    .split(",")
    .filter(Boolean),
  catalog: {
    sprint: { load: async () => ({ Sprint, labDrive, Reducers }) },
    edited: { load: async () => ({ Sprint: EditedSprint, labDrive }) },
    album: { load: async () => ({ Album }) },
    guest: {
      load: async () => ({
        guest: loadRustModels(
          new Uint8Array(await (await fetch("./board.wasm")).arrayBuffer()),
        ),
      }),
    },
  },
  queries: ["SELECT count(*)::int AS n FROM ph_events"],
  ...(namespace.startsWith("processor-")
    ? {
        processors: ["reader", "writer"].map((source) => ({
          name: source,
          revision: "v1",
          create: processorFactory,
          config: { source },
          allowDispatch: source === "writer",
        })),
      }
    : {}),
  ...(namespace.startsWith("ph-queries-")
    ? { processors: [{ name: "goals", revision: "v1", create: goalsFactory }] }
    : {}),
  allowAdmin: (method) =>
    method === "repair.resetChannel" ||
    (namespace.startsWith("processor-") &&
      ["processors.rerun", "catchUp.setPriority", "catchUp.sweepNow"].includes(
        method,
      )),
  ...(partitioned || namespace.startsWith("wallet-")
    ? {
        wallet: {
          partitioned,
          peers: ["/graphql/r", "/redirect"].map((path) => ({
            url: new URL(path, location.href).href,
          })),
          resolve: async ({ user, appKey }) => {
            const response = await fetch("/credentials", {
              method: "POST",
              body: JSON.stringify({ user, appKey }),
              redirect: "error",
            });
            return response.ok ? response.json() : null;
          },
        },
      }
    : team
      ? {
          wallet: {
            ...renownWallet({
              authority,
              peers: [{ url: "${origin}/graphql/r" }],
            }),
            partitioned: false,
          },
          signerCredentials: searchParams.has("unasked")
            ? undefined
            : signerCredentials({ switchboardUrl: authority }),
        }
      : {
          verifyIdentity: (user) =>
            user.address === "0x123" &&
            user.chainId === 1 &&
            user.networkId === "eip155",
        }),
  autoSync: false,
  approve: async ({ args }) => {
    if (args[2]?.[0]?.input?.goal === "Slow approval") await approval.promise;
    if (args[0] === "delayed") await new Promise((r) => setTimeout(r, 180));
    return args[0] !== "forbidden";
  },
});
// Leaves the journal as a purge received from another host would, after this
// worker stopped its reactor and before the next worker reads the journal. So
// this is a restart between purge and delivery.
function purgeAtClose(id, type) {
  const { journal } = host;
  const close = journal.close;
  journal.close = async () => {
    await purge(journal, id, type);
    await close.call(journal);
  };
}
async function purge(journal, id, type) {
  const action = {
    id: "purge-" + id,
    type: "PURGE_DOCUMENT",
    scope: "document",
    timestampUtcMs: "2026-03-01T00:00:00.000Z",
    input: { documentId: id, documentType: type, requestId: "test" },
  };
  await journal.transaction(async (tx) => {
    const { rows } = await tx.query(
      "UPDATE ph_owner SET head=head+1 WHERE owner=$1 RETURNING head::int",
      [journal.owner],
    );
    const value = {
      ordinal: rows[0].head,
      marker: {
        id: action.id,
        index: 0,
        skip: 0,
        hash: "",
        timestampUtcMs: action.timestampUtcMs,
        action,
      },
      sourcePeer: "another-host",
      collections: [id],
    };
    const record = { namespace: "reactor.purged", key: id, revision: 1, value };
    const key =
      btoa("main").replace(/=+$/, "") +
      ":" +
      btoa(id).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    await tx.query(
      "DELETE FROM ph_records WHERE namespace IN ('reactor.head','reactor.view') AND key=$1",
      [key],
    );
    await tx.query("INSERT INTO ph_records VALUES ($1,$2,$3)", [
      record.namespace,
      id,
      JSON.stringify(record),
    ]);
    await tx.query("DELETE FROM ph_events WHERE document_id=$1", [id]);
    await tx.query("INSERT INTO ph_purged VALUES ($1)", [id]);
  });
}
// Replaces one record again and again without a cleanup, as releases before
// the cleanup did. The last value stays and must be valid.
async function fill({ copies, size, broken, space }) {
  if (space !== undefined) limitSpace(space);
  const record = (value) =>
    JSON.stringify({ namespace: "test", key: "fill", revision: 1, value });
  await host.journal.transaction(async (tx) => {
    for (let i = 0; i < copies; i++) {
      let text = "";
      while (text.length < size)
        text += btoa(
          String.fromCharCode(...crypto.getRandomValues(new Uint8Array(3072))),
        );
      await tx.query(
        "INSERT INTO ph_records VALUES ('test','fill',$1) ON CONFLICT(namespace,key) DO UPDATE SET body=excluded.body",
        [record(i === copies - 1 ? "" : text)],
      );
    }
    if (broken)
      await tx.query("INSERT INTO ph_records VALUES ('test','broken','{')");
  });
}
// Refuses values as a browser without space does, until this worker ends.
function limitSpace(values) {
  const { put } = IDBObjectStore.prototype;
  IDBObjectStore.prototype.put = function (...entry) {
    if (values-- > 0) return put.apply(this, entry);
    throw new DOMException("no space", "QuotaExceededError");
  };
}
// Writes this number of parts and one more, but never lets the browser finish.
// So the worker ends in the middle of the change when its page closes.
function neverFinish(parts) {
  const { put } = IDBObjectStore.prototype;
  IDBObjectStore.prototype.put = function (value, key) {
    const request = put.call(this, value, key);
    if (!String(key).includes("\n") || parts-- !== 0) return request;
    const more = () => (this.count().onsuccess = more);
    more();
    new BroadcastChannel("test-held").postMessage(parts);
    return request;
  };
}
if (searchParams.has("space")) limitSpace(Number(searchParams.get("space")));
if (searchParams.has("hold")) neverFinish(Number(searchParams.get("hold")));
// What the pages of a test asked the Reactor for, and the size of the answers.
let tally = { calls: {}, bytes: 0 };
if (searchParams.has("tally")) {
  const { call } = host;
  host.call = async (id, method, args) => {
    const value = await call.call(host, id, method, args);
    tally.calls[method] = (tally.calls[method] ?? 0) + 1;
    tally.bytes += JSON.stringify(value ?? null).length;
    return value;
  };
}
// The numbers since the last question, once nothing runs any more.
async function count() {
  for (let calm = 0; calm < 5; calm = host.inflight.size ? 0 : calm + 1)
    await new Promise((resolve) => setTimeout(resolve, 20));
  const counted = tally;
  tally = { calls: {}, bytes: 0 };
  return counted;
}
async function open(port) {
  port.addEventListener("message", async (e) => {
    if (e.data?.k === "test-tally")
      port.postMessage({ k: "test-tallied", ...(await count()) });
    if (e.data?.k === "test-approve") approval.resolve();
    if (e.data?.k === "test-fill")
      await fill(e.data).then(
        () => port.postMessage({ k: "test-filled" }),
        (error) => port.postMessage({ k: "test-filled", error: String(error) }),
      );
    if (e.data?.k === "test-purge") {
      purgeAtClose(e.data.id, e.data.type);
      port.postMessage({ k: "test-purged" });
    }
    if (e.data?.k === "test-stop") {
      await host.close();
      self.close();
    }
  });
  await ready;
  host.connect(port);
}
if ("onconnect" in self) self.onconnect = (e) => open(e.ports[0]);
else
  self.onmessage = (e) => {
    if (e.ports[0]) open(e.ports[0]);
  };
