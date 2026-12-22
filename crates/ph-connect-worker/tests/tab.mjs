import { clearStorage, connect } from "../js/client.mjs";
import { attachProfile } from "../js/profile.mjs";
import { Sprint } from "../../../interop/sprint.ts";
const sql = "SELECT count(*)::int AS n FROM ph_events";
globalThis.boot = async (
  namespace,
  shared = true,
  version = 4,
  packages = "sprint",
  appBuildId,
) => {
  const url = `./owner.mjs?namespace=${namespace}&packages=${packages}`;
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
