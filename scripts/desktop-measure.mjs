#!/usr/bin/env node
// What the native desktop app needs: the time of the start, memory, the
// processor, the time of a frame and the size of the program. docs/desktop.md
// describes the results.
//
//   npm run measure:desktop                     builds the app and measures it
//   npm run measure:desktop -- --program FILE   measures this program
//   npm run measure:desktop -- --repeat 3       three times, with the spread
//   npm run measure:desktop -- --check          fails above the limits
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import {
  mkdirSync,
  mkdtempSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { arch, cpus, platform, release, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { exceeded, format, rows, summary } from "./load/desktop.mjs";

const root = fileURLToPath(new URL("../", import.meta.url));
const { values: options } = parseArgs({
  options: {
    program: { type: "string" },
    documents: { type: "string", default: "10000" },
    operations: { type: "string", default: "20000" },
    // The seconds without input. A minute shows also what runs rarely.
    idle: { type: "string", default: "60" },
    repeat: { type: "string", default: "1" },
    output: { type: "string" },
    check: { type: "boolean", default: false },
  },
});
const whole = (name) => {
  const value = Number(options[name]);
  if (!Number.isInteger(value) || value < 1)
    throw Error(`--${name} needs a whole number above 0`);
  return value;
};
const [documents, operations, idle, repeat] = [
  "documents",
  "operations",
  "idle",
  "repeat",
].map(whole);

const suffix = platform() === "win32" ? ".exe" : "";
const program = resolve(
  options.program ?? join(root, "target/release/ph-desktop" + suffix),
);
if (!options.program)
  execFileSync(
    "cargo",
    ["build", "--quiet", "--locked", "--release", "-p", "ph-desktop"],
    { cwd: root, stdio: "inherit" },
  );

const temporary = mkdtempSync(join(tmpdir(), "ph-measure-"));
const env = Object.fromEntries(
  Object.entries(process.env).filter(([name]) => !name.startsWith("PH_")),
);

/** Run the app and return its events. `started` runs after its first ones. */
async function app(folder, args, started = () => undefined) {
  const start = Date.now();
  const child = spawn(
    program,
    ["--data-dir", join(temporary, folder), ...args],
    {
      cwd: temporary,
      env,
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  const ended = once(child, "close");
  let problem = "";
  child.stderr.on("data", (text) => (problem += text));
  const timer = setTimeout(() => child.kill(), (idle + 180) * 1000);
  const events = { start };
  try {
    for await (const line of createInterface({ input: child.stdout }))
      if (line.startsWith("{")) {
        const { event, ...fields } = JSON.parse(line);
        events[event] = fields;
        if (event === "started") started();
      }
    const [code, signal] = await ended;
    if (code !== 0)
      throw Error(
        `the app ended with ${code ?? signal}. It needs a display that shows its window.\n${problem}`,
      );
    return events;
  } finally {
    clearTimeout(timer);
  }
}

let filled;
async function measure(run) {
  // The second start is the usual one: the profile exists and the system has
  // the program in memory.
  const profile = "empty-" + run;
  await app(profile, ["--measure", "1"]);
  // The app reports only its own time and memory. So the documents can be
  // written during the minute without input.
  const empty = await app(profile, ["--measure", String(idle)], () => {
    filled ??= Promise.all([
      app("large", ["--measure-data", String(documents)]),
      app("history", ["--measure-history", String(operations)]),
    ]);
    filled.catch(() => undefined);
  });
  await filled;
  const large = await app("large", ["--measure", "5"]);
  const history = await app("history", ["--measure", "5"]);
  return {
    size: statSync(program).size,
    start: empty.usable.at - empty.start,
    memory: empty.started.memory,
    processor: (empty.idle.processor / empty.idle.seconds) * 100,
    frames: empty.idle.frames,
    largeStart: large.usable.at - large.start,
    largeMemory: large.started.memory,
    scrolledMemory: large.scroll.memory,
    restedMemory: large.rested.memory,
    frame: large.scroll.median,
    slowFrame: large.scroll.p95,
    historyStart: history.usable.at - history.start,
    historyMemory: history.started.memory,
    historyPage: history.history.ms,
  };
}

try {
  console.info(
    `${platform()} ${release()} ${arch()}, ${cpus()[0]?.model ?? "unknown processor"}, ${documents} documents, ${operations} operations`,
  );
  const runs = [];
  while (runs.length < repeat) runs.push(await measure(runs.length + 1));
  const result = summary(runs);
  for (const row of rows) console.info(format(row, result[row.key]));
  if (options.output) {
    const file = resolve(options.output);
    mkdirSync(dirname(file), { recursive: true });
    const system = { platform: platform(), release: release(), arch: arch() };
    writeFileSync(
      file,
      JSON.stringify({ system, documents, operations, runs }, null, 2),
    );
  }
  const problems = options.check ? exceeded(result, platform()) : [];
  for (const problem of problems) console.error("FAIL  " + problem);
  if (problems.length) process.exitCode = 1;
} finally {
  // WebView2 and SQLite can hold a file for a moment on Windows.
  rmSync(temporary, { recursive: true, force: true, maxRetries: 10 });
}
