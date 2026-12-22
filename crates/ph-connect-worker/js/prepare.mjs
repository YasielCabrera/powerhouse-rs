import { attachProfile } from "./profile.mjs";
import { showProblem } from "../../ph-connect/js/problem.mjs";

// Await this from the application entry before importing Connect. Key storage
// uses a dedicated worker so Safari never clones a CryptoKey in a SharedWorker.
export async function prepareConnect({ namespace, version }) {
  if (!/^[A-Za-z0-9._-]{1,128}$/.test(namespace ?? ""))
    throw new Error("Set connect.instance.namespace");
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
          ["The local workspace did not start.", error.message],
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
