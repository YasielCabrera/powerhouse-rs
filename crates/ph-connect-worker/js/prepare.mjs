import { attachProfile } from "./profile.mjs";
import { announce } from "./presence.mjs";
import { localWorkspace } from "./support.mjs";
import { showProblem } from "../../ph-connect/js/problem.mjs";

// A tab of the TypeScript site keeps its worker alive. That worker can have the
// address and the name of the new one, and it does not answer to a profile.
const earlierWorker = async (namespace) => {
  const { held = [] } = (await navigator.locks?.query()) ?? {};
  return held.some(({ name }) => name === "ph-connect:pglite:" + namespace);
};

// The offline copy of the TypeScript site answers with its own worker, and it
// stays until all tabs of the site are closed. Take it away and load the page
// once again. Open tabs of the earlier site keep the copy. The new page then
// installs its own.
const OFFLINE = "ph-offline-copy";
async function withoutEarlierCopy(url) {
  // The browser also stores this answer, so its own earlier one goes away.
  const answer = await fetch(url, { cache: "no-cache" }).catch(() => {});
  if (!answer?.ok || (await answer.text()).includes("asset-worker-")) {
    try {
      sessionStorage.removeItem(OFFLINE);
    } catch {}
    return;
  }
  const { controller } = navigator.serviceWorker ?? {};
  if (!controller) return;
  let first = false;
  try {
    first = !sessionStorage.getItem(OFFLINE);
    sessionStorage.setItem(OFFLINE, "1");
  } catch {}
  if (first) {
    const registration = await navigator.serviceWorker.getRegistration();
    // Another tab can have installed the new one already.
    if (registration?.active === controller) await registration.unregister();
    location.reload();
    await new Promise(() => {});
  }
  throw new Error(
    "This browser still has files of an earlier version. Close all tabs of this site, then open it again.",
  );
}

// The wait for a worker below shows one that does not start. A slow connection
// can need longer than that for the files, so get them first. The browser then
// has them. A worker whose download stands still would also hold up the next
// attempt, so do not start one then. It reports other errors itself.
const download = async (url) => {
  const stop = new AbortController();
  let timer;
  const arrived = () => {
    clearTimeout(timer);
    timer = setTimeout(() => stop.abort(), 15000);
  };
  arrived();
  try {
    const { body } = await fetch(url, { signal: stop.signal });
    const reader = body.getReader();
    while (!(await reader.read()).done) arrived();
  } catch {
    if (stop.signal.aborted)
      throw new Error("The connection to the site is too slow or stopped");
  } finally {
    clearTimeout(timer);
  }
};

// Await this from the application entry before importing Connect. Key storage
// uses a dedicated worker so Safari never clones a CryptoKey in a SharedWorker.
export async function prepareConnect({ namespace, version }) {
  if (!/^[A-Za-z0-9._-]{1,128}$/.test(namespace ?? ""))
    throw new Error("Set connect.instance.namespace");
  if (!(await localWorkspace(namespace))) return;
  const url = new URL("./reactor.worker.js", import.meta.url);
  if (version) url.searchParams.set("v", version);
  const keys = new URL("./key-worker.js", import.meta.url);
  const own = globalThis.__phProfileWorker;
  // `packWorker` puts in the addresses of these two.
  const program = new URL("./program.js", import.meta.url);
  const wasm = new URL("./ph_connect_worker_bg.wasm", import.meta.url);
  const files = [url, program, wasm, ...(own ? [] : [keys])];
  const key = "ph-reactor-gen:" + namespace;
  let generation;
  try {
    generation = localStorage.getItem(key);
  } catch {}
  for (let attempt = 1; ; attempt++) {
    const name =
      "ph-reactor:" + namespace + (generation ? "#" + generation : "");
    try {
      // An earlier worker has its files. It sends its own events to each page.
      // A page that listens early knows soon that it is not the right one.
      if (attempt === 1 && !(await earlierWorker(namespace)))
        await Promise.all([withoutEarlierCopy(url), ...files.map(download)]);
      const signer = await attachProfile({
        namespace,
        owner: new SharedWorker(url, { name, type: "module" }),
        worker: own?.() ?? new Worker(keys, { type: "module" }),
      });
      await announce("ph-reactor:" + namespace);
      return signer;
    } catch (error) {
      // That worker retired. Connect reads the name of the next one.
      if (!error.workerGen || attempt === 3) {
        // Connect does not load after this, so it cannot show the reason.
        showProblem(
          "ph-boot-error",
          (await earlierWorker(namespace))
            ? [
                "An earlier version of this site is still open in another tab. Close its tabs, then retry.",
              ]
            : ["The local workspace did not start.", error.message],
          { Retry: undefined },
        );
        throw error;
      }
      generation = error.workerGen;
      try {
        localStorage.setItem(key, generation);
      } catch {}
    }
  }
}
