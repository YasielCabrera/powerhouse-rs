// The first module of the worker thread. Each part of the package gets its own
// copy of the second module, and all copies use one copy of the first.
import { registerHooks } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { randomUUID } from "node:crypto";
import { workerData } from "node:worker_threads";

const { modules } = workerData;
delete workerData.modules;
const name = join(process.cwd(), ".ph-" + randomUUID() + ".mjs");
const base = pathToFileURL(name).href;
const sources = { "?session": modules.session };
registerHooks({
  resolve(specifier, context, next) {
    const url =
      specifier === "ph:session" && context.parentURL?.startsWith(base)
        ? base + "?session"
        : specifier;
    if (url.startsWith(base)) return { url, shortCircuit: true };
    return next(specifier, context);
  },
  load(url, context, next) {
    if (!url.startsWith(base)) return next(url, context);
    const source = sources[url.slice(base.length)] ?? modules.part;
    return { format: "module", source, shortCircuit: true };
  },
});
const { serveProcess } = await import(base + "?session");
serveProcess(async (part) => (await import(base + "?part=" + part)).dispatch);
