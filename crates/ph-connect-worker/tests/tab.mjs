import { clearStorage, connect } from "../js/client.mjs";
import { attachProfile } from "../js/profile.mjs";
import { send } from "../js/transfer.mjs";
import { localAttachmentService } from "../js/attachments.mjs";
import { Album } from "./files-model.ts";
import { Sprint } from "../../../interop/sprint.ts";
// A page has the same request functions as a worker.
globalThis.upload = async (path, size) => {
  const { signal } = new AbortController();
  let blocks = 0;
  const init = { method: "PUT", body: new Blob([new Uint8Array(size)]) };
  const url = new URL(path, location.href).href;
  const answer = await send(url, init, signal, () => blocks++);
  return { status: answer.status, received: await answer.json(), blocks };
};
const sql = "SELECT count(*)::int AS n FROM ph_events";
globalThis.boot = async (
  namespace,
  shared = true,
  version = 4,
  packages = "sprint",
  appBuildId,
  more = "",
) => {
  const url = `./owner.mjs?namespace=${namespace}&packages=${packages}${more}`;
  const reloads = [];
  const bootErrors = [];
  // As in Connect, a reload can name the worker that all tabs open next.
  const key = "ph-reactor-gen:" + namespace;
  const generation = localStorage.getItem(key);
  const name = "connect-" + namespace + (generation ? "#" + generation : "");
  let port, worker;
  if (shared) {
    globalThis.retireProfile = await attachProfile({
      namespace,
      owner: new SharedWorker(url, {
        type: "module",
        name,
      }),
      worker: new Worker("./key-worker.mjs", { type: "module" }),
    });
    worker = new SharedWorker(url, {
      type: "module",
      name,
    });
    port = worker.port;
  } else {
    const channel = new MessageChannel();
    port = channel.port1;
    worker = new Worker(url, { type: "module" });
    worker.postMessage({ k: "port" }, [channel.port2]);
  }
  worker.onerror = (e) =>
    console.error("worker failed", e.message, e.filename, e.lineno);
  const clear = () =>
    clearStorage(new SharedWorker(url, { type: "module", name }).port);
  Object.assign(globalThis, { port, worker, reloads, bootErrors, clear });
  const session = await connect(port, {
    version,
    appBuildId,
    onReload: (reason, workerGen) => {
      reloads.push(reason);
      if (workerGen && localStorage.getItem(key) === generation)
        localStorage.setItem(key, workerGen);
    },
    onIdentityRejected: () => reloads.push("identity rejected"),
    onBootError: (message) => bootErrors.push(message),
  });
  Object.assign(globalThis, {
    session,
    client: session.client,
    Sprint,
    sql,
  });
  return session.info;
};

// Asks the worker of the test, and waits for its answer.
globalThis.ask = (k, answer, more) =>
  new Promise((resolve) => {
    const listen = ({ data }) => {
      if (data?.k !== answer) return;
      port.removeEventListener("message", listen);
      resolve(data);
    };
    port.addEventListener("message", listen);
    port.postMessage({ k, ...more });
  });

const until = async (ready) => {
  for (const end = performance.now() + 15000; ;) {
    const value = await ready().catch(() => undefined);
    if (value) return value;
    if (performance.now() > end) throw Error("the state did not occur");
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
};
const hexOf = (digest) =>
  Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
// Attaches a file to a document of files, and reads it later.
const fileName = "large.bin";
globalThis.attach = async (id, size) => {
  const parts = Array.from({ length: size / 65536 }, () =>
    crypto.getRandomValues(new Uint8Array(65536)),
  );
  const type = { mimeType: "application/octet-stream", fileName };
  const upload = await localAttachmentService(session.router).reserve(type);
  const file = await upload.send(new Blob(parts));
  const add = Album.actions.addFile({ file: file.ref });
  await (
    await client.write.execute(id, "main", [add])
  ).readable;
  return file;
};
globalThis.digest = async (documentId, ref) => {
  const files = localAttachmentService(session.router);
  const { body } = await files.get(ref, { documentId });
  const bytes = await new Response(body).arrayBuffer();
  const hash = await crypto.subtle.digest("SHA-256", bytes);
  return hexOf(hash);
};
// Two workers of one page share a drive over a port. There is no server.
globalThis.shareFiles = async (namespace) => {
  const open = async (name) => {
    await boot(namespace + name, true, 4, "album");
    return { ...session, files: localAttachmentService(session.router) };
  };
  const [left, right] = [await open("-left"), await open("-right")];
  const content = crypto.getRandomValues(new Uint8Array(65536));
  const film = new Blob(Array(40).fill(content));
  const share = async (name) => {
    const drive = await (
      await left.client.write.drives.create({ global: { name } })
    ).document();
    const draft = await left.client.read.newDocument("lab/album");
    const file = await left.client.write.drives.addFile(drive.header.id, draft);
    await file.readable;
    const upload = await left.files.reserve({
      mimeType: "video/mp4",
      fileName: name + ".mp4",
    });
    const { ref, hash } = await upload.send(new Blob([film, name]));
    const { id } = draft.header;
    const add = Album.actions.addFile({ file: ref });
    await (
      await left.client.write.execute(id, "main", [add])
    ).readable;
    return { drive: drive.header.id, documentId: id, ref, hash };
  };
  const [shared, other] = [await share("shared"), await share("other")];
  const adopt = (to, port, channelName = "local") =>
    to.router.request(
      (id) => ({
        k: "adopt-sync-peer",
        id,
        peerId: "reference",
        channelName,
        remoteName: channelName,
        collectionIdKey: "drive.main." + shared.drive,
        filter: { branch: "", documentId: [], scope: [] },
        port,
      }),
      { transfer: [port] },
    );
  const { port1, port2 } = new MessageChannel();
  await adopt(left, port1);
  await adopt(right, port2);
  const received = await until(async () => {
    const { header, body } = await right.files.get(shared.ref, shared);
    const digest = await crypto.subtle.digest(
      "SHA-256",
      await new Response(body).arrayBuffer(),
    );
    return { header, hash: hexOf(digest) };
  });
  // The next file arrives before anybody opens it.
  const held = async () =>
    right.request({ k: "inspector-op", method: "attachments.info", args: [] });
  const before = await held();
  const { ref } = await (
    await left.files.reserve({ mimeType: "text/plain", fileName: "next.txt" })
  ).send(new Blob(["next"]));
  const add = Album.actions.addFile({ file: ref });
  await (
    await left.client.write.execute(shared.documentId, "main", [add])
  ).readable;
  await until(async () => (await held()).held === before.held + 1);

  // This page is the next peer, and asks for files itself.
  const raw = new MessageChannel();
  const answers = [];
  raw.port1.onmessage = ({ data }) => {
    if (data.kind === "hello" && !data.reply)
      raw.port1.postMessage({ ...data, channelId: "raw", reply: true });
    if (data.id) answers.push(data);
  };
  await adopt(left, raw.port2, "raw");
  const ask = async ({ documentId, hash }) => {
    const id = crypto.randomUUID();
    const file = { protocol: "ph-files/v1", kind: "fetch", documentId, hash };
    raw.port1.postMessage({ ...file, id });
    const answer = await until(async () => answers.find((a) => a.id === id));
    raw.port1.postMessage({ ...file, kind: "cancel", id });
    return answer.kind;
  };
  await until(async () => (await ask(shared)) === "begin");
  const refused = [
    await ask(other),
    await ask({ ...shared, hash: other.hash }),
    await ask({ ...shared, hash: "0".repeat(64) }),
  ];
  return { shared, received, refused, size: film.size + "shared".length };
};
