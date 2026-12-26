// The WebAssembly form of ph-http in Node, and with `--workerd` in the runtime
// of Cloudflare Workers. It needs the program wasm-bindgen.
//   node interop/fetch-client.mjs [--workerd] [--no-build]
import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { bindings } from "../crates/ph-connect-worker/js/bindgen.mjs";
import { check } from "./fetch-cases.mjs";

const wasm32 = ["--target", "wasm32-unknown-unknown"];
if (!process.argv.includes("--no-build"))
  execFileSync(
    "cargo",
    ["build", "--quiet", "--locked", "--release", "-p", "ph-http"].concat(
      ["--example", "fetch_probe"],
      wasm32,
    ),
    { stdio: "inherit" },
  );

/** The module runs in this process. */
async function here(out) {
  const { initSync, Probe } = await import(
    pathToFileURL(join(out, "probe.js")).href
  );
  initSync({ module: readFileSync(join(out, "probe_bg.wasm")) });
  await check((...limits) => new Probe(...limits), false);
}

/** Each call is a request to a Worker, which has the module. */
const worker = `
import { initSync, Probe } from "./probe.js";
import module from "./probe.wasm";
initSync({ module });
export default {
  async fetch(request) {
    const { limits, name, values } = await request.json();
    const probe = new Probe(...limits.map((limit) => limit ?? undefined));
    return Response.json(await probe[name](...values));
  },
};
`;
async function inWorkerd(out) {
  const { serve } = await import("./workerd.mjs");
  copyFileSync(join(out, "probe_bg.wasm"), join(out, "probe.wasm"));
  writeFileSync(join(out, "worker.js"), worker);
  const server = await serve(out, {
    // Without this, a Worker reaches only public addresses.
    services: ['(name = "computer", network = (allow = ["private"]))'],
    worker: `modules = [
    (name = "worker.js", esModule = embed "worker.js"),
    (name = "probe.js", esModule = embed "probe.js"),
    (name = "probe.wasm", wasm = embed "probe.wasm"),
  ],
  globalOutbound = "computer",`,
  });
  const probe = (...limits) => {
    const call =
      (name) =>
      (...values) =>
        server.ask(name, {
          method: "POST",
          body: JSON.stringify({ limits, name, values }),
        });
    const names = ["get", "first", "leave", "put"];
    return Object.fromEntries(names.map((name) => [name, call(name)]));
  };
  try {
    // An S3 address refuses an upload without a length.
    await check(probe, true);
  } finally {
    await server.stop();
  }
}

const out = mkdtempSync(join(tmpdir(), "ph-fetch-"));
try {
  const target = process.env.CARGO_TARGET_DIR ?? "target";
  const file = "wasm32-unknown-unknown/release/examples/fetch_probe.wasm";
  bindings(resolve(target, file), out, "probe");
  await (process.argv.includes("--workerd") ? inWorkerd : here)(out);
  console.log("The fetch form keeps every rule");
} finally {
  rmSync(out, { recursive: true, force: true, maxRetries: 10 });
}
