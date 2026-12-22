// Run the same store-free Rust application against both GraphQL authorities.
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { rust } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";
import { loadRustModels } from "../crates/ph-model-wasm/js/model.mjs";

const load = (name) =>
  loadRustModels(
    readFileSync(
      "target/wasm32-unknown-unknown/release/examples/" + name + "_model.wasm",
    ),
  );
const board = load("board");
const drive = load("reactor_drive");

async function exercise(name, open) {
  const proc = spawn("target/debug/examples/online", ["--handshake"], {
    stdio: ["pipe", "pipe", "pipe"],
  });
  const done = once(proc, "close");
  const lines = createInterface({ input: proc.stdout })[Symbol.asyncIterator]();
  const timer = setTimeout(() => proc.kill("SIGKILL"), 60000);
  let failures = "";
  proc.stderr.setEncoding("utf8").on("data", (part) => {
    failures += part;
  });
  let peer;
  try {
    const trusted = JSON.parse((await lines.next()).value);
    peer = await open(trusted);
    proc.stdin.end(peer.url + "\n");
    for await (const line of lines) console.log(name, line);
    const [code] = await done;
    if (code !== 0) throw Error(name + " client: " + failures);
  } finally {
    clearTimeout(timer);
    if (proc.exitCode === null) proc.kill("SIGKILL");
    await peer?.close();
  }
}
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const outcomes = await Promise.allSettled([
  exercise("Rust", () => rust("--board")),
  exercise("TypeScript", (trusted) =>
    startServer(
      [...board.documentModels, ...drive.documentModels],
      undefined,
      {
        keys,
        address: "0x0000000000000000000000000000000000000011",
        token: async () => undefined,
        trusted,
        indexDrives: true,
      },
      board.upgradeManifests,
    ),
  ),
]);
const rejected = outcomes.filter((o) => o.status === "rejected");
if (rejected.length)
  throw new AggregateError(
    rejected.map((r) => r.reason),
    "Online client failed",
  );
