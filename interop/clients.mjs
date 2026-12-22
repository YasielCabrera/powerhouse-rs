// Compare observable read/write client semantics on the same model,
// independently executed by TypeScript, Rust plus Node, and browser Wasm.
import { deepStrictEqual, ok } from "node:assert";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { mkdir, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { isDeepStrictEqual } from "node:util";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { startServer } from "./server.ts";
import { examine } from "./client-cases.mjs";
import {
  launch,
  browserName,
} from "../crates/ph-connect-worker/tests/launch.mjs";
import { serveFixtures } from "../crates/ph-connect-worker/tests/fixtures.mjs";

const dir = "target/conformance/clients";
await mkdir(dir, { recursive: true });
const plain = (obj) => JSON.parse(JSON.stringify(obj));
async function record(name, results) {
  await writeFile(
    dir + "/" + name + ".json",
    JSON.stringify(results, null, 2) + "\n",
  );
}
const reference = await startServer([], undefined, {
  keys: await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build(),
  address: "0x0000000000000000000000000000000000000011",
  token: async () => undefined,
  trusted: {
    address: "0x0000000000000000000000000000000000000022",
    key: "fixture",
  },
});
let expected;
try {
  expected = plain(await examine(reference));
  ok(expected.ops.flat().length === 7);
  ok(expected.all.flat().length === 14);
  ok(expected.child.ref.length === 2);
  ok(expected.deniedByReducer.applied === false);
  await record("typescript", expected);
} finally {
  await reference.close();
}

async function compare(name, result) {
  const observed = plain(result);
  await record(name, observed);
  const keys = Object.keys(expected);
  const failures = keys.filter(
    (k) => !isDeepStrictEqual(expected[k], observed[k]),
  );
  if (failures.length) {
    console.error(name, "mismatches", failures.join(", "));
    for (const key of failures) deepStrictEqual(observed[key], expected[key]);
  }
  deepStrictEqual(observed, expected);
  console.log(
    "PASS ",
    name,
    keys.length,
    "client observations across drafts, jobs, paging, changes, errors and document state",
  );
}
if (process.argv.includes("--browser")) {
  const origin = createServer(serveFixtures);
  origin.listen(0, "127.0.0.1");
  await once(origin, "listening");
  let browser;
  try {
    browser = await launch();
    const page = await browser.newPage();
    page.on("pageerror", (e) => console.error(e.message));
    await page.goto("http://127.0.0.1:" + origin.address().port);
    await page.waitForFunction(() => typeof boot === "function");
    await page.evaluate(() => boot("clients-" + crypto.randomUUID()));
    const observed = await page.evaluate(examine);
    await page.evaluate(() => session.close());
    await compare(browserName, observed);
  } finally {
    await browser?.close();
    origin.closeAllConnections();
    await new Promise((r) => origin.close(r));
  }
} else {
  const stdout = execFileSync(
    process.env.PH_PACKAGE_CLIENTS ?? "target/debug/examples/package_clients",
    [],
    { encoding: "utf8", timeout: 30000, stdio: ["ignore", "pipe", "inherit"] },
  );
  await compare("package", JSON.parse(stdout));
}
