// The Windows command line cannot hold a large module. Read exactly the
// host-supplied byte count before the first JSON request. Do not create a
// temporary executable or change import resolution from the package root.
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { join } from "node:path";
import { randomUUID } from "node:crypto";

const count = Number(process.argv.pop());
if (!Number.isSafeInteger(count) || count <= 0 || count > 4 * 1024 * 1024)
  throw new Error("Invalid embedded module length");

const stream = process.stdin;
const source = await new Promise((resolve, reject) => {
  function cleanup() {
    stream.off("readable", read);
    stream.off("end", failed);
    stream.off("error", failed);
  }
  function failed(cause) {
    cleanup();
    reject(cause ?? new Error("Truncated embedded module"));
  }
  function read() {
    const buf = stream.read(count);
    if (!buf) return;
    if (buf.length !== count) return failed();
    cleanup();
    resolve(buf.toString("utf8"));
  }
  stream.on("readable", read);
  stream.once("end", failed);
  stream.once("error", failed);
});

const entry = pathToFileURL(
  join(process.cwd(), ".ph-" + randomUUID() + ".mjs"),
).href;
const hooks = registerHooks({
  resolve(specifier, context, next) {
    if (specifier === entry) return { url: entry, shortCircuit: true };
    return next(specifier, context);
  },
  load(url, context, next) {
    if (url !== entry) return next(url, context);
    hooks.deregister();
    return { format: "module", source, shortCircuit: true };
  },
});
await import(entry);
