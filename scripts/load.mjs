#!/usr/bin/env node
// Load test: the release build of the server, and clients over HTTP and
// WebSocket. docs/operations.md describes the results.
//
//   npm run load                      under two minutes
//   npm run load -- --profile soak    15 minutes, with tokens of one minute
//   npm run load -- --profile long    10,000 documents, 200 drives, 100 clients
//   npm run load -- --profile day     the same for 24 hours, with less memory
import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import {
  appendFileSync,
  closeSync,
  createWriteStream,
  fdatasyncSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  readdirSync,
  rmSync,
  statfsSync,
  statSync,
  writeFileSync,
  writeSync,
} from "node:fs";
import { cpus, platform, release, tmpdir, totalmem } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { createServer } from "node:net";
import { failures, growth, thin } from "./load/verdict.mjs";

const root = fileURLToPath(new URL("../", import.meta.url));
process.chdir(root);

const MB = 2 ** 20;
const profiles = {
  short: {
    clients: 8,
    drives: 10,
    documents: 200,
    minutes: 1,
    session: 20,
    edits: 8,
    "local-edits": 4,
    reads: 8,
    lists: 4,
    history: 2,
    workflows: 1,
    uploads: 1,
    creates: 0.5,
    replicas: 8,
    slow: 0,
    "token-seconds": 3600,
    "restart-at": 0,
    "quiet-seconds": 60,
    "max-memory-mb": 2048,
    "max-client-memory-mb": 1024,
  },
  // Everything that a day has, in a quarter of an hour: tokens end, a
  // subscriber falls behind, the server starts again, and memory has to stop
  // growing.
  soak: {
    clients: 20,
    drives: 20,
    documents: 400,
    minutes: 15,
    session: 60,
    edits: 30,
    "local-edits": 10,
    reads: 20,
    lists: 10,
    history: 5,
    workflows: 2,
    uploads: 1,
    creates: 0.1,
    replicas: 10,
    slow: 1,
    "token-seconds": 60,
    "restart-at": 3,
    "quiet-seconds": 60,
    "max-memory-mb": 700,
    "max-client-memory-mb": 700,
  },
  long: {
    clients: 100,
    drives: 200,
    documents: 10000,
    minutes: 45,
    session: 600,
    edits: 5,
    "local-edits": 5,
    reads: 10,
    lists: 5,
    history: 2,
    workflows: 1,
    uploads: 0.5,
    creates: 0.05,
    replicas: 100,
    slow: 0,
    "token-seconds": 3600,
    "restart-at": 0,
    "quiet-seconds": 300,
    "max-memory-mb": 2048,
    "max-client-memory-mb": 2048,
  },
};
profiles.day = {
  ...profiles.long,
  minutes: 1440,
  replicas: 25,
  slow: 1,
  "restart-at": 90,
  "max-memory-mb": 750,
  "max-client-memory-mb": 750,
};
const help = `Usage: npm run load -- [options]

  --profile short|soak|long|day
                          Sizes and rates (short)
  --store sqlite|postgres PostgreSQL needs initdb and pg_ctl on PATH (sqlite)
  --clients --drives --documents --minutes
                          Sizes, instead of those of the profile
  --edits --local-edits --reads --lists --history --workflows --uploads
  --creates               Requests per second of all clients together
  --upload-kb N           Size of an uploaded file (64)
  --sync-seconds N        Time between two exchanges of a replica (2)
  --replicas N            How many clients also have a store of their own
  --session N             Seconds until a client moves to another drive, with a
                          new replica if it has one
  --slow N                More subscribers, which are slower than the edits
  --token-seconds N       How long a token is valid. The clients renew it
  --restart-at N          Start the server again after N minutes (0 is never)
  --quiet-seconds N       Rest after the load, until the memory of an idle server
                          is measured
  --seed N                Repeats the same choices (1)
  --max-memory-mb N       Stop when the server uses more
  --max-client-memory-mb N
                          Stop when the clients use more
  --max-store-gb N        Stop when the store is larger (20)
  --min-free-gb N         Stop when the disk has less room (5)
  --directory PATH        Folder for the temporary data (target/load)
  --output FILE           The result as JSON (target/load/result.json)
  --no-build              Use the programs of an earlier build
  --server FILE           Test this ph-switchboard, for example an older one
  --keep                  Keep the data of the server
  --keep-going            Continue after an error. The run still fails

Stop a run early with Ctrl+C. It then still compares the documents.
Press it again to stop at once.`;
const numbers = [...Object.keys(profiles.short), "upload-kb", "sync-seconds"]
  .concat("seed", "max-store-gb", "min-free-gb")
  .map((name) => [name, { type: "string" }]);
const { values } = parseArgs({
  options: {
    profile: { type: "string", default: "short" },
    store: { type: "string", default: "sqlite" },
    directory: { type: "string", default: "target/load" },
    output: { type: "string", default: "target/load/result.json" },
    "no-build": { type: "boolean" },
    server: { type: "string" },
    keep: { type: "boolean" },
    "keep-going": { type: "boolean" },
    help: { type: "boolean" },
    ...Object.fromEntries(numbers),
  },
});
if (values.help) {
  console.log(help);
  process.exit(0);
}
if (!profiles[values.profile])
  throw Error("--profile is short, soak, long or day");
if (!["sqlite", "postgres"].includes(values.store))
  throw Error("--store is sqlite or postgres");
const size = {
  "upload-kb": 64,
  "sync-seconds": 2,
  seed: 1,
  "max-store-gb": 20,
  "min-free-gb": 5,
  ...profiles[values.profile],
};
for (const [name] of numbers)
  if (values[name] !== undefined) {
    size[name] = Number(values[name]);
    if (!(size[name] >= 0)) throw Error(`--${name} needs a number`);
  }
size.replicas = Math.min(size.replicas, size.clients);
if (size["restart-at"] >= size.minutes) size["restart-at"] = 0;
const plan = {
  clients: size.clients,
  replicas: size.replicas,
  slow: size.slow,
  tokenSeconds: size["token-seconds"],
  drives: size.drives,
  documents: size.documents,
  seed: size.seed,
  syncEvery: size["sync-seconds"],
  session: size.session,
  editsPerSecond: size.edits,
  localEditsPerSecond: size["local-edits"],
  readsPerSecond: size.reads,
  listsPerSecond: size.lists,
  historyPerSecond: size.history,
  workflowRunsPerSecond: size.workflows,
  uploadsPerSecond: size.uploads,
  createsPerSecond: size.creates,
  uploadBytes: size["upload-kb"] * 1024,
  driveModel: "powerhouse/reactor-drive",
};

const run = (command, args) =>
  execFileSync(command, args, { encoding: "utf8" }).trim();
const suffix = platform() === "win32" ? ".exe" : "";
const program = (name) => resolve("target/release", name + suffix);
const switchboard = resolve(values.server ?? program("ph-switchboard"));
if (!values["no-build"])
  execFileSync(
    "cargo",
    [
      "build",
      "--quiet",
      "--locked",
      "--release",
      "-p",
      "ph-switchboard",
    ].concat(["--bins", "--example", "load_clients"]),
    { stdio: "inherit" },
  );

// Observation of processes. Linux tells all of it, macOS only the memory.

const read = (file) => {
  try {
    return readFileSync(file, "utf8");
  } catch {
    return "";
  }
};
const field = (text, name) =>
  Number(text.match(new RegExp(`^${name}:\\s+(\\d+)`, "m"))?.[1] ?? 0);
/** The process and everything that it started. */
function family(pid) {
  if (platform() !== "linux") return [pid];
  let threads = [];
  try {
    threads = readdirSync(`/proc/${pid}/task`);
  } catch {
    // The process ended.
  }
  // Each thread has the children that it started itself.
  const children = threads
    .map((id) => read(`/proc/${pid}/task/${id}/children`))
    .flatMap((text) => text.split(" ").filter(Boolean));
  return [pid, ...children.flatMap(family)];
}
/**
 * Memory in MB, processor time in seconds, open files, threads and connections
 * to SQLite.
 */
function observe(pid) {
  if (platform() === "darwin")
    return { memory: Number(run("ps", ["-o", "rss=", "-p", pid])) / 1024 };
  if (platform() !== "linux") return {};
  const sum = {
    memory: 0,
    resident: 0,
    cpu: 0,
    files: 0,
    threads: 0,
    sqlite: 0,
  };
  for (const id of family(pid)) {
    const memory = read(`/proc/${id}/smaps_rollup`);
    const status = read(`/proc/${id}/status`);
    const stat = read(`/proc/${id}/stat`);
    const times = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
    // The system can take back the pages of files, so they do not count.
    sum.memory +=
      field(memory, "Pss_Anon") +
      field(memory, "Pss_Shmem") +
      field(memory, "SwapPss");
    sum.resident += field(status, "VmRSS");
    sum.cpu += (Number(times[11] ?? 0) + Number(times[12] ?? 0)) / 100;
    sum.threads += field(status, "Threads");
    try {
      // Each connection to SQLite has a thread with this name. Its files can
      // stay open after it.
      for (const thread of readdirSync(`/proc/${id}/task`))
        if (read(`/proc/${id}/task/${thread}/comm`).startsWith("sqlx-sqlite"))
          sum.sqlite++;
      sum.files += readdirSync(`/proc/${id}/fd`).length;
    } catch {
      // The process ended, or it belongs to somebody else.
    }
  }
  sum.memory /= 1024;
  sum.resident /= 1024;
  return sum;
}
function bytes(path) {
  let sum = 0;
  let entries = [];
  try {
    entries = readdirSync(path, { withFileTypes: true });
  } catch {
    // A database removes files while it works.
  }
  for (const entry of entries) {
    const file = join(path, entry.name);
    if (entry.isDirectory()) sum += bytes(file);
    else
      try {
        sum += statSync(file).size;
      } catch {
        // See above.
      }
  }
  return sum;
}
/**
 * How long the disk takes to keep a small write, in ms. A store waits for this
 * at each commit, and some disks take 30 times longer in one minute than in
 * the next. Without this number, that looks like a change of the server.
 */
function flush(folder) {
  const path = join(folder, "flush");
  const file = openSync(path, "w");
  const times = Array.from({ length: 9 }, () => {
    writeSync(file, Buffer.alloc(4096, 1));
    const start = performance.now();
    fdatasyncSync(file);
    return performance.now() - start;
  });
  closeSync(file);
  return times.sort((a, b) => a - b)[4];
}
const round = (value, digits = 1) =>
  value === undefined ? undefined : Number(value.toFixed(digits));

// The run

mkdirSync(values.directory, { recursive: true });
mkdirSync(dirname(resolve(values.output)), { recursive: true });
const folder = mkdtempSync(join(resolve(values.directory), "run-"));
const series = values.output.replace(/(\.json)?$/, ".samples.jsonl");
writeFileSync(series, "");
const cleanups = [];
const result = { passed: false, failures: [] };
/** Ends the programs of this run and removes its data. */
async function cleanup() {
  for (let next = cleanups.pop(); next; next = cleanups.pop())
    try {
      await next();
    } catch (error) {
      result.failures.push(error.message);
    }
  if (!values.keep) rmSync(folder, { recursive: true, force: true });
}
let stopped;
let interrupt = () => {};
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"])
  process.on(signal, async () => {
    if (stopped) await cleanup().finally(() => process.exit(1));
    stopped = "somebody stopped the run";
    interrupt();
  });

function database() {
  const socket = mkdtempSync(join(tmpdir(), "ph-load-"));
  const data = join(folder, "postgres");
  cleanups.push(() => rmSync(socket, { recursive: true, force: true }));
  const quiet = { stdio: ["ignore", "ignore", "inherit"] };
  execFileSync(
    "initdb",
    ["--locale=C", "--encoding=UTF8", "--username=load", "--auth=trust"].concat(
      ["--pgdata", data],
    ),
    quiet,
  );
  writeFileSync(
    join(data, "postgresql.auto.conf"),
    `listen_addresses = ''\nunix_socket_directories = '${socket}'\n`,
  );
  const control = (...args) =>
    execFileSync(
      "pg_ctl",
      ["-D", data, "-l", join(folder, "postgres.log"), "-w", ...args],
      quiet,
    );
  control("start");
  cleanups.push(() => control("-m", "fast", "stop"));
  const sql = (text) =>
    run("psql", ["-XqAt", "-h", socket, "-U", "load", "-c", text, "postgres"]);
  return {
    data,
    sql,
    version: sql("SHOW server_version"),
    pid: Number(read(join(data, "postmaster.pid")).split("\n")[0]),
    url: `postgresql://load@${encodeURIComponent(socket)}/postgres?sslmode=disable`,
  };
}

function lines(child) {
  const waiting = [];
  const seen = [];
  const listeners = {};
  let closed = false;
  createInterface({ input: child.stdout })
    .on("line", (line) => {
      const value = JSON.parse(line);
      // What a program says by itself is not the answer to a command.
      for (const kind of ["sample", "error", "event"])
        if (value[kind]) return listeners[kind]?.(value[kind]);
      const next = waiting.shift();
      if (next) next.resolve(value);
      else seen.push(value);
    })
    .on("close", () => {
      closed = true;
      for (const next of waiting) next.reject(Error("the program ended"));
    });
  return {
    on: (kind, listener) => (listeners[kind] = listener),
    next: () =>
      seen.length
        ? Promise.resolve(seen.shift())
        : closed
          ? Promise.reject(Error("the program ended"))
          : new Promise((resolve, reject) => waiting.push({ resolve, reject })),
  };
}
async function end(child, signal) {
  if (child.exitCode !== null || child.signalCode !== null)
    return child.exitCode;
  const closed = once(child, "close");
  if (signal) child.kill(signal);
  else child.stdin.end();
  const timer = setTimeout(() => child.kill("SIGKILL"), 60000);
  const [code] = await closed;
  clearTimeout(timer);
  return code;
}

// Ctrl+C in a terminal reaches all programs of its group. The programs of this
// run have a group of their own, so that the run can end them in order.
const apart = { detached: true, windowsHide: true };
// The rest of the environment can have settings of a real server, such as its
// database.
const system = Object.fromEntries(
  ["PATH", "HOME", "USERPROFILE", "TMPDIR", "TMP", "TEMP", "SystemRoot"]
    .filter((name) => process.env[name] !== undefined)
    .map((name) => [name, process.env[name]]),
);

const token = randomBytes(24).toString("hex");
/**
 * A free port that no system gives to a connection by itself. Otherwise a
 * client could take the port of the server while that one starts again.
 */
async function freePort() {
  for (;;) {
    const port = 20000 + Math.floor(Math.random() * 10000);
    const probe = createServer().listen(port, "127.0.0.1");
    const free = await once(probe, "listening").then(
      () => true,
      () => false,
    );
    if (!free) continue;
    probe.close();
    await once(probe, "close");
    return port;
  }
}
async function serve(config, environment) {
  const log = createWriteStream(join(folder, "server.log"), { flags: "a" });
  const start = Date.now();
  const child = spawn(switchboard, ["--config", config], {
    cwd: folder,
    env: { ...system, RUST_LOG: "warn", NO_COLOR: "1", ...environment },
    stdio: ["ignore", "pipe", "pipe"],
    ...apart,
  });
  cleanups.push(() => end(child, "SIGTERM"));
  child.stderr.pipe(log);
  const output = lines(child);
  const { url } = await output.next().catch(() => {
    throw Error(
      "the server did not start:\n" + read(join(folder, "server.log")),
    );
  });
  const ready = () =>
    fetch(url + "/ready", { signal: AbortSignal.timeout(10000) }).then(
      (answer) => answer.ok,
      () => false,
    );
  while (!(await ready())) {
    if (Date.now() - start > 300000) throw Error("the server is not ready");
    await delay(20);
  }
  return { child, url, seconds: (Date.now() - start) / 1000 };
}
async function metrics(url) {
  const response = await fetch(url + "/metrics", {
    headers: { authorization: `Bearer ${token}` },
  });
  const text = await response.text();
  const value = (name) =>
    Number(text.match(new RegExp(`^${name} (\\S+)`, "m"))?.[1] ?? 0);
  const used = value("powerhouse_memory_used_bytes");
  return {
    operations: value("powerhouse_log_head"),
    queued: value("powerhouse_queue_depth"),
    waitingForConnection: value("powerhouse_db_pool_waiting"),
    serverErrors: value("powerhouse_http_server_errors_total"),
    // An earlier version does not tell it.
    usedMb: used ? round(used / MB) : undefined,
  };
}

const step = (id, config) => ({
  id,
  key: id,
  pieceName: "@powerhousedao/piece-core",
  pieceVersion: "1",
  actionName: "assert",
  config,
});
const started = Date.now();
const progress = (text) =>
  console.log(
    `${String(Math.round((Date.now() - started) / 1000)).padStart(6)} s  ${text}`,
  );

try {
  const commit = run("git", ["rev-parse", "HEAD"]);
  const changed = run("git", ["status", "--porcelain", "--untracked-files=no"]);
  result.version = {
    commit: commit + (changed ? " with changes" : ""),
    rust: run("rustc", ["--version"]),
    ...(values.server && { server: values.server }),
  };
  result.machine = {
    processor: cpus()[0].model.trim(),
    threads: cpus().length,
    memoryGb: round(totalmem() / 2 ** 30),
    system: `${platform()} ${release()} ${process.arch}`,
  };
  result.options = { profile: values.profile, store: values.store, ...size };

  plan.folder = join(folder, "replicas");
  mkdirSync(plan.folder);
  const clients = spawn(
    program(`examples/load_clients`),
    [JSON.stringify(plan)],
    { stdio: ["pipe", "pipe", "inherit"], ...apart },
  );
  cleanups.push(() => end(clients));
  const answers = lines(clients);
  const tell = (command) => clients.stdin.write(JSON.stringify(command) + "\n");
  const reported = new Set();
  answers.on("error", ({ kind, code, text }) => {
    if (reported.size < 20)
      progress(`ERROR ${text}${code ? ` (code ${code})` : ""}`);
    reported.add(text);
    if (!values["keep-going"] && !stopped) {
      stopped = `the first error, in ${kind}: ${text}`;
      interrupt();
    }
  });
  /** Something that the run cannot pass any more. */
  function hopeless(reason) {
    if (!result.failures.includes(reason)) {
      progress(`ERROR ${reason}`);
      result.failures.push(reason);
    }
    if (values["keep-going"] || stopped) return;
    stopped = reason;
    interrupt();
  }
  const ask = async (command) => {
    tell(command);
    return (await answers.next()).done;
  };

  const data = join(folder, "data");
  mkdirSync(data, { mode: 0o700 });
  const { administrator } = await ask({
    accounts: join(data, "credentials.json"),
  });
  const environment = {
    PH_METRICS_TOKEN: token,
    PH_WORKFLOWS_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
  };
  const pg = values.store === "postgres" ? database() : undefined;
  if (pg) environment.LOAD_DATABASE = pg.url;
  const config = join(folder, "server.json");
  const steps = [step("first", { value: "{{trigger.payload.ready}}" })].concat(
    step("second", { value: "x" }),
    step("third", { value: "{{trigger.payload.ready}}" }),
  );
  writeFileSync(
    config,
    JSON.stringify({
      node: {
        dataDir: data,
        examples: true,
        systemModels: true,
        ...(pg && { postgresEnv: "LOAD_DATABASE" }),
      },
      server: { host: "127.0.0.1", port: await freePort(), metrics: true },
      authorization: {
        policy: "DOCUMENT_PERMISSIONS",
        admins: [administrator],
        protectedByDefault: false,
      },
      attachments: { enabled: true },
      workflows: [
        {
          id: "load",
          definition: {
            trigger: {
              id: "start",
              pieceName: "@powerhousedao/piece-core",
              pieceVersion: "1",
              triggerName: "manual",
            },
            steps,
            edges: ["start", "first", "second"].map((from, i) => ({
              id: `to-${steps[i].id}`,
              from,
              to: steps[i].id,
              port: "next",
            })),
          },
        },
      ],
    }),
  );
  let server = await serve(config, environment);
  let earlierErrors = 0;
  const serverLog = () =>
    read(join(folder, "server.log")).split("\n").filter(Boolean);
  const isError = (line) => /\bERROR\b|panicked at/.test(line);
  result.store = pg ? `PostgreSQL ${pg.version}` : "SQLite";
  const stored = () =>
    bytes(data) - bytes(join(data, "attachments")) + (pg ? bytes(pg.data) : 0);

  let last;
  const samples = [];
  async function sample(requests) {
    const now = {
      time: Date.now(),
      server: observe(server.child.pid),
      clients: observe(clients.pid),
      ...(pg && { postgres: observe(pg.pid) }),
    };
    const busy = (name) => {
      const before = last?.[name]?.cpu;
      if (before === undefined) return undefined;
      const seconds = (now.time - last.time) / 1000;
      return round((now[name].cpu - before) / seconds, 2);
    };
    const line = {
      at: requests?.at ?? 0,
      ...(await metrics(server.url).catch(() => ({}))),
      storeMb: round(stored() / MB),
      diskFlushMs: round(flush(folder), 2),
      attachmentsMb: round(bytes(join(data, "attachments")) / MB),
      requests: requests?.requests,
      errors: requests?.errors,
    };
    for (const name of ["server", "clients", ...(pg ? ["postgres"] : [])])
      line[name] = {
        memoryMb: round(now[name].memory),
        residentMb: round(now[name].resident),
        processors: busy(name),
        files: now[name].files,
        threads: now[name].threads,
        sqlite: now[name].sqlite,
      };
    if (requests?.used) line.clients.usedMb = round(requests.used / MB);
    last = now;
    appendFileSync(series, JSON.stringify(line) + "\n");
    return line;
  }
  function guard(line) {
    const disk = statfsSync(folder);
    const free = (disk.bavail * disk.bsize) / 2 ** 30;
    const reason =
      line.server.memoryMb > size["max-memory-mb"]
        ? `the server uses ${line.server.memoryMb} MB of memory`
        : line.clients.memoryMb > size["max-client-memory-mb"]
          ? `the clients use ${line.clients.memoryMb} MB of memory`
          : line.storeMb + line.attachmentsMb > size["max-store-gb"] * 1024
            ? `the store has ${line.storeMb} MB`
            : free < size["min-free-gb"]
              ? `the disk has only ${round(free)} GB of room`
              : undefined;
    if (reason && !stopped) {
      stopped = reason;
      interrupt();
    }
    // The verdict counts these at the end.
    if (values["keep-going"] || stopped) return;
    const logged = serverLog().find(isError);
    if (logged) stopped = `the server logged an error: ${logged}`;
    else if (line.serverErrors)
      stopped = `the server answered ${line.serverErrors} requests with an error`;
    if (stopped) {
      progress(`ERROR ${stopped}`);
      interrupt();
    }
  }

  progress(`fills ${plan.drives} drives with ${plan.documents} documents`);
  result.fill = await ask({ fill: server.url });
  const first = await sample();
  result.fill.storeMb = first.storeMb;
  result.fill.server = first.server;

  const seconds = size.minutes * 60;
  const report = Math.min(60, Math.max(5, seconds / 60));
  interrupt = () => tell({ op: "stop" });
  if (stopped) interrupt();
  let pending = Promise.resolve();
  const lost = (error) => {
    if (stopped) return;
    stopped = `it could not measure: ${error.message}`;
    interrupt();
  };
  // The clients wait while the server starts again.
  const again = async () => {
    const paused = new Promise((resolve) => answers.on("event", resolve));
    tell({ op: "pause" });
    await paused;
    try {
      // A new process counts from 0.
      earlierErrors += (await metrics(server.url)).serverErrors;
      const code = await end(server.child, "SIGTERM");
      if (code !== 0) hopeless(`the server ended with ${code}`);
      server = await serve(config, environment);
      result.restartInRunSeconds = round(server.seconds, 2);
      progress(`started the server again in ${result.restartInRunSeconds} s`);
    } finally {
      // Without a server they fail, but they must not wait for ever.
      tell({ op: "resume" });
    }
  };
  let restart = size["restart-at"] * 60;
  answers.on("sample", (requests) => {
    const measured = pending.then(async () => {
      const line = await sample(requests);
      samples.push(line);
      guard(line);
      if (restart && line.at >= restart && !stopped) {
        restart = 0;
        await again();
        // The processor time of a new process starts at 0.
        last = undefined;
      }
      const errors = Object.values(line.errors).reduce((a, b) => a + b, 0);
      const edit = line.requests.edit;
      progress(
        `${line.at} s of the run, ${line.operations} operations, server ` +
          `${line.server.memoryMb} MB with ${line.usedMb} in use and ${line.server.processors} processors, ` +
          `clients ${line.clients.memoryMb} MB with ${line.clients.usedMb} in use, ` +
          `store ${line.storeMb} MB, flush ${line.diskFlushMs} ms, edit p95 ${edit?.p95} ms, ${errors} errors`,
      );
    });
    pending = measured.catch(lost);
  });
  progress(`runs ${plan.clients} clients for ${size.minutes} minutes`);
  result.run = await ask({ op: "run", seconds, report });
  await pending;
  result.expected = {
    // A client renews its token after at most 80 percent of its life.
    renewal: size["token-seconds"] < size.minutes * 60,
    slow: size.slow > 0,
    restart: size["restart-at"] > 0,
    // Other systems have another allocator and count the pages of files too. An
    // older server can have another one and does not tell what it uses.
    idle: platform() === "linux" && !values.server,
  };
  result.samples = thin(samples, 120);
  const flushes = samples.map((line) => line.diskFlushMs).sort((a, b) => a - b);
  result.diskFlushMs = {
    least: flushes[0],
    middle: flushes[flushes.length >> 1],
    most: flushes.at(-1),
  };
  result.memory = {
    // The allocator keeps free blocks after a busy moment. Only this number has
    // the memory of SQLite and other C code.
    server: growth(
      samples.map((line) => [line.at, line.server.memoryMb]),
      samples.at(-1)?.usedMb ? 32 : undefined,
    ),
    // What the Rust code of the server has in use. It keeps the permissions of
    // each document, and the load creates new ones in the second half.
    used: growth(
      samples.map((line) => [line.at, line.usedMb]),
      2 + (size.creates * seconds * 0.02) / 2,
    ),
    ...(pg && {
      postgres: growth(
        samples.map((line) => [line.at, line.postgres.memoryMb]),
      ),
    }),
    clients: growth(samples.map((line) => [line.at, line.clients.memoryMb])),
  };

  progress("compares the documents");
  result.check = await ask({ op: "check" });
  // Errors after the last edit count too.
  for (const name of ["errors", "messages", "ends"])
    result.run[name] = result.check[name];

  // The memory that both keep when nobody asks for anything.
  progress(`rests for ${size["quiet-seconds"]} seconds`);
  const rested = Date.now() + size["quiet-seconds"] * 1000;
  while (!stopped && Date.now() < rested) await delay(500);
  if (!stopped) {
    const at = (samples.at(-1)?.at ?? 0) + size["quiet-seconds"];
    const line = await sample({ at, ...(await ask({ op: "memory" })) });
    const idle = (name, usedMb) => ({
      usedMb,
      memoryMb: line[name].memoryMb,
      threads: line[name].threads,
      // Each open connection to SQLite can keep 2 MB of pages.
      pagesMb: 2 * line[name].sqlite,
      peakMb: result.memory[name]?.peakMb ?? 0,
    });
    result.idle = {
      server: idle("server", line.usedMb),
      clients: idle("clients", line.clients.usedMb),
    };
    for (const [name, { memoryMb, usedMb }] of Object.entries(result.idle))
      progress(`the idle ${name}: ${memoryMb} MB with ${usedMb} in use`);
  }

  // Requests of one client on a quiet server.
  result.quiet = {};
  for (const kind of stopped ? [] : ["poll", "list"]) {
    const rows = async () => {
      // The database counts late: a connection reports once a second.
      await delay(2500);
      const text = pg.sql(
        "SELECT sum(seq_tup_read + coalesce(idx_tup_fetch, 0)) FROM pg_stat_user_tables",
      );
      return { rows: Number(text), at: Date.now() };
    };
    const times = 20;
    if (!pg) {
      result.quiet[kind] = await ask({ op: "probe", kind, times });
      continue;
    }
    // The server also reads by itself. That part does not belong to the calls.
    const first = await rows();
    await delay(10000);
    const before = await rows();
    const itself = (before.rows - first.rows) / (before.at - first.at);
    result.quiet[kind] = await ask({ op: "probe", kind, times });
    const after = await rows();
    const read = after.rows - before.rows - itself * (after.at - before.at);
    result.quiet[kind].rows = round(read / times);
    result.quiet.rowsPerSecondOfServer = round(itself * 1000);
  }
  const { serverErrors } = await metrics(server.url);
  const code = await end(server.child, "SIGTERM");
  if (code !== 0) result.failures.push(`the server ended with ${code}`);
  server = await serve(config, environment);
  result.restartSeconds = round(server.seconds, 2);
  result.restarted = await ask({ op: "restarted", url: server.url });
  const log = serverLog();
  result.server = {
    errors: earlierErrors + serverErrors,
    logLines: log.length,
    firstLogLines: log.slice(0, 20),
    errorLines: log.filter(isError),
  };
} catch (error) {
  result.failures.push(error.message);
} finally {
  await cleanup();
}
result.failures.push(...failures(result));
if (result.run)
  progress(`ended subscriptions: ${JSON.stringify(result.run.ends)}`);
if (stopped) result.failures.push(`the run ended early: ${stopped}`);
result.passed = result.failures.length === 0;
writeFileSync(values.output, JSON.stringify(result, null, 2) + "\n");

if (result.run) {
  console.log(
    `\n${"request".padEnd(14)}${["count", "per s", "p50 ms", "p95 ms", "p99 ms", "errors"].map((v) => v.padStart(9)).join("")}`,
  );
  for (const [kind, line] of Object.entries(result.run.requests))
    console.log(
      kind.padEnd(14) +
        [line.count, line.perSecond, line.p50, line.p95, line.p99]
          .concat(result.run.errors[kind] ?? 0)
          .map((v) => String(v).padStart(9))
          .join(""),
    );
}
for (const failure of result.failures) console.error("FAIL  " + failure);
if (result.passed) console.log("PASS  " + values.output);
process.exitCode = result.passed ? 0 : 1;
