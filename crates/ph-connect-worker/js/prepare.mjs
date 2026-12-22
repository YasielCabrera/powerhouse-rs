import { attachProfile } from "./profile.mjs";

// Await this from the application entry before importing Connect. Key storage
// uses a dedicated worker so Safari never clones a CryptoKey in a SharedWorker.
export async function prepareConnect({ namespace, version }) {
  if (!/^[A-Za-z0-9._-]{1,128}$/.test(namespace ?? ""))
    throw new Error("Set connect.instance.namespace");
  const url = new URL("./reactor.worker.js", import.meta.url);
  if (version) url.searchParams.set("v", version);
  let generation;
  try {
    generation = localStorage.getItem("ph-reactor-gen:" + namespace);
  } catch {}
  const name = "ph-reactor:" + namespace + (generation ? "#" + generation : "");
  return attachProfile({
    namespace,
    owner: new SharedWorker(url, { name, type: "module" }),
    worker:
      globalThis.__phProfileWorker?.() ??
      new Worker(new URL("./key-worker.js", import.meta.url), {
        type: "module",
      }),
  });
}
