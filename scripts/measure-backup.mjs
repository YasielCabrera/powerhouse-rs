// The memory and the time of `ph-rs backup` and `ph-rs restore`. This fills a
// store with signed operations first, so 500,000 of them need some minutes:
//
//     node scripts/measure-backup.mjs 500000
//
// It works on Linux, which tells the most memory that a process had.
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const operations = process.argv[2] ?? "500000";
const program = (name) => join(root, "target/release", name);
const folder = mkdtempSync(join(tmpdir(), "ph-backup-"));
const at = (name) => join(folder, name);

/** Runs a command and returns its answer, its seconds and its memory in MB. */
async function measure(...args) {
  const begin = performance.now();
  const child = spawn(program("ph-rs"), ["--examples", ...args], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  let memory = 0;
  const look = setInterval(() => {
    try {
      const status = readFileSync(`/proc/${child.pid}/status`, "utf8");
      memory = Number(/VmHWM:\s+(\d+)/.exec(status)?.[1] ?? memory);
    } catch {
      // It has ended.
    }
  }, 20);
  const answer = [];
  child.stdout.on("data", (data) => answer.push(data));
  const [code] = await once(child, "close");
  clearInterval(look);
  if (code !== 0) throw Error(`ph-rs ${args.join(" ")} failed`);
  return {
    ...JSON.parse(Buffer.concat(answer)),
    seconds: Math.round((performance.now() - begin) / 1000),
    megabytes: Math.round(memory / 1024),
  };
}
const size = (path) => `${Math.round(statSync(path).size / 1e6)} MB`;

try {
  const cargo = ["build", "--locked", "--release", "-q"];
  const options = { cwd: root, stdio: "inherit" };
  execFileSync("cargo", [...cargo, "-p", "ph-cli"], options);
  execFileSync(
    "cargo",
    [...cargo, "-p", "ph-reactor", "--example", "fill"],
    options,
  );
  const database = at("source/reactor.sqlite3");
  mkdirSync(at("source"));
  execFileSync(program("examples/fill"), [operations, database], options);
  const backup = await measure("--data-dir", at("source"), "backup", at("a"));
  const target = ["--data-dir", at("target")];
  const restore = await measure(...target, "restore", at("a"));
  if (restore.head !== backup.head) throw Error("the heads differ");
  console.table({
    store: { size: size(database), operations: backup.operations },
    archive: { size: size(at("a/store.jsonl.gz")) },
    backup: { seconds: backup.seconds, megabytes: backup.megabytes },
    restore: { seconds: restore.seconds, megabytes: restore.megabytes },
  });
} finally {
  rmSync(folder, { recursive: true });
}
