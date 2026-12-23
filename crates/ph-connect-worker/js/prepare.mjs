import { attachProfile } from "./profile.mjs";
import { localWorkspace } from "./support.mjs";
import { showProblem } from "../../ph-connect/js/problem.mjs";

// A tab of the TypeScript site keeps its worker alive. That worker can have the
// address and the name of the new one, and it does not answer to a profile.
const earlierWorker = async (namespace) => {
  const { held = [] } = (await navigator.locks?.query()) ?? {};
  return held.some(({ name }) => name === "ph-connect:pglite:" + namespace);
};

// Await this from the application entry before importing Connect. Key storage
// uses a dedicated worker so Safari never clones a CryptoKey in a SharedWorker.
export async function prepareConnect({ namespace, version }) {
  if (!/^[A-Za-z0-9._-]{1,128}$/.test(namespace ?? ""))
    throw new Error("Set connect.instance.namespace");
  if (!(await localWorkspace(namespace))) return;
  const url = new URL("./reactor.worker.js", import.meta.url);
  if (version) url.searchParams.set("v", version);
  const key = "ph-reactor-gen:" + namespace;
  let generation;
  try {
    generation = localStorage.getItem(key);
  } catch {}
  for (let attempt = 1; ; attempt++) {
    const name =
      "ph-reactor:" + namespace + (generation ? "#" + generation : "");
    try {
      return await attachProfile({
        namespace,
        owner: new SharedWorker(url, { name, type: "module" }),
        worker:
          globalThis.__phProfileWorker?.() ??
          new Worker(new URL("./key-worker.js", import.meta.url), {
            type: "module",
          }),
      });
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
