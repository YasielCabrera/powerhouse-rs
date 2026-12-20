// A disposable pair. Keep one side offline until the operator explicitly syncs.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { hashDocumentStateForScope } from "document-model";
import { openModel } from "./host.ts";
import { ledger } from "./ledger.ts";
import { cli } from "./peer.ts";
import { startServer } from "./server.ts";

const help = `Each side edits its own copy until you run sync.

  ts add 3 Design         Add an entry in the TypeScript reactor
  rs add 5 Build          Add an entry in the Rust replica
  ts title Release        Change the title on either side with ts or rs
  undo  /  redo           Undo or redo on the TypeScript side
  sync                    Pull and push, then compare both copies
  info                    Show commands to join from another terminal
  show  /  help  /  quit  Inspect entries, see commands or exit

The drive and local journal are temporary. Quitting removes them.`;

const dir = await mkdtemp(join(tmpdir(), "ph-lab-"));
const rust = cli(join(dir, "ledger.json"));
const host = openModel(ledger);
const hub = await startServer();
try {
  const { header } = await hub.create(ledger.definition.model.documentType);
  const id = header.id;
  await rust("follow", hub.driveId, id);
  await rust("sync", hub.url);

  async function status(detail = false) {
    const [left, right] = await Promise.all([hub.read.get(id), rust("show")]);
    const a = Reflect.get(left.state, "global");
    const b = right.global;
    const hash = hashDocumentStateForScope(left);
    console.log(
      "  TypeScript   %s points   %s",
      a.total,
      JSON.stringify(a.title),
    );
    console.log(
      "  Rust         %s points   %s   (%s pending)",
      b.total,
      JSON.stringify(b.title),
      right.pending,
    );
    console.log(
      hash === right.hash
        ? "  Same state hash   " + hash
        : "  Different state hashes",
    );
    if (detail) {
      console.log("  TypeScript entries", a.entries);
      console.log("  Rust entries", b.entries);
    }
  }

  async function handle(line: string) {
    if (line === "help") return console.log(help);
    if (line === "info") {
      const peer =
        './target/debug/powerhouse-rs "' + join(dir, "another.json") + '"';
      return console.log(
        "\nFrom the repository root in a second terminal, run these once\n" +
          "  " +
          peer +
          " follow " +
          hub.driveId +
          " " +
          id +
          "\n" +
          "  " +
          peer +
          " sync " +
          hub.url +
          "\n" +
          "  " +
          peer +
          ' edit SET_TITLE \'{"title":"Second Rust peer"}\'\n' +
          "  " +
          peer +
          " sync " +
          hub.url +
          "\n" +
          "\nThen run sync back here. Quitting removes both journals.\n",
      );
    }
    if (line === "show") return status(true);
    if (line === "sync") {
      const { exchange } = await rust("sync", hub.url);
      console.log(
        "  Pulled %d   Pushed %d   Acknowledged through %d",
        exchange.pulled,
        exchange.pushed,
        exchange.acknowledged,
      );
    } else if (line === "undo" || line === "redo") {
      await (
        await hub.write[line](id)
      ).readable;
    } else {
      const add = /^(ts|rs) add (-?\d+) (.+)$/.exec(line);
      const title = /^(ts|rs) title (.+)$/.exec(line);
      if (!add && !title)
        throw new Error("Unknown command. Type help for examples.");
      const side = add?.[1] ?? title![1];
      const action = add
        ? ledger.actions.addEntry({
            id: randomUUID(),
            points: Number(add[2]),
            label: add[3],
          })
        : ledger.actions.setTitle({ title: title![2] });
      if (side === "ts") {
        // Catch rejected inputs before they become failed rows on the server.
        const state = Reflect.get((await hub.read.get(id)).state, "global");
        host.step(JSON.stringify({ state, action }));
        await (
          await hub.write.execute(id, "main", [action])
        ).readable;
      } else {
        await rust("edit", action.type, JSON.stringify(action.input));
      }
    }
    await status();
  }

  console.log("\nPowerhouse Rust lab\n" + help + "\n");
  await status();
  const input = createInterface({
    input: process.stdin,
    output: process.stdout,
    prompt: "lab> ",
  });
  input.on("SIGINT", () => input.close());
  if (process.stdin.isTTY) input.prompt();
  try {
    for await (const raw of input) {
      const line = raw.trim();
      if (line === "quit" || line === "exit") break;
      try {
        if (line) await handle(line);
      } catch (error) {
        console.error(error instanceof Error ? error.message : String(error));
        if (!process.stdin.isTTY) process.exitCode = 1;
      }
      if (process.stdin.isTTY) input.prompt();
    }
  } finally {
    input.close();
  }
} finally {
  await hub.close();
  await rm(dir, { recursive: true, force: true });
}
