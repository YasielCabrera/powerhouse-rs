// Starts and measures one server. Both are measured from outside, the same way.
import { spawn, execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync, openSync, readdirSync, lstatSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { client } from "./load.mjs";
const here = import.meta.dirname;
export const RUST = process.env.RUST_BIN;
export const TS = join(here, "ts/node_modules/@powerhousedao/switchboard/dist/index.mjs");
export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const run = (cmd, args) => { try { return execFileSync(cmd, args, { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }); } catch (e) { return e.stdout ?? ""; } };
export async function start(target, port, dir, { pg, env = {}, config = {} } = {}) {
  mkdirSync(dir, { recursive: true });
  const log = openSync(join(dir, "server.log"), "a");
  let cmd, args, more = {};
  if (target === "ts") {
    cmd = process.execPath; args = [TS];
    more = { PH_SWITCHBOARD_PORT: String(port), NODE_ENV: "production", ...(pg && { PH_REACTOR_DATABASE_URL: pg, PH_SWITCHBOARD_DATABASE_URL: pg, DATABASE_URL: pg }) };
  } else {
    const file = join(dir, "server.json");
    writeFileSync(file, JSON.stringify({ node: { dataDir: join(dir, "data"), systemModels: true, documentDrive: true, ...(pg && { postgresEnv: "BENCH_PG" }) }, server: { host: "127.0.0.1", port }, authorization: { policy: "OPEN" }, attachments: { enabled: true }, ...config }));
    cmd = RUST; args = ["--config", file]; more = pg ? { BENCH_PG: pg } : {};
  }
  const began = performance.now();
  const child = spawn(cmd, args, { cwd: dir, env: { PATH: process.env.PATH, HOME: process.env.HOME, TMPDIR: process.env.TMPDIR, ...(process.env.REACTOR_WORKERS && { REACTOR_WORKERS: process.env.REACTOR_WORKERS }), ...more, ...env }, stdio: ["ignore", log, log] });
  process.once("exit", () => child.kill("SIGKILL"));
  let gone = false; child.once("exit", (code, signal) => { gone = `${code} ${signal}`; });
  const send = client(port);
  for (;;) {
    if (gone) throw new Error(`${target} ended: ${gone}, see ${dir}/server.log`);
    if (performance.now() - began > 120000) { child.kill("SIGKILL"); throw new Error(`${target} did not start`); }
    try { const r = await send({ query: '{findDocuments(search:{type:"powerhouse/document-drive"},paging:{limit:1}){items{id}}}' }); if (!r.bad) break; } catch {}
    await sleep(10);
  }
  const ready = performance.now() - began;
  return { target, port, dir, pid: child.pid, ready, send,
    async stop() { const t = performance.now(); if (gone) return 0; child.kill("SIGTERM"); while (!gone && performance.now() - t < 30000) await sleep(5); const ms = performance.now() - t; if (!gone) { child.kill("SIGKILL"); await sleep(300); } return ms; } };
}
// Linux: the processor time in steps of 10 ms, memory in MB. "footprint" is what
// only this process has: changed pages and swap, without the pages of files.
const proc = (pid, name) => readFileSync(`/proc/${pid}/${name}`, "utf8");
export const cpu = (pid) => { const f = proc(pid, "stat").replace(/^.*\) /, "").split(" "); return (Number(f[11]) + Number(f[12])) / 100; };
export function memory(pid) {
  const kb = (text, key) => Number(new RegExp(`^${key}:\\s+(\\d+) kB`, "m").exec(text)?.[1] ?? 0) / 1024;
  const all = proc(pid, "smaps_rollup"), status = proc(pid, "status");
  return { rss: Math.round(kb(all, "Rss")), footprint: Math.round(kb(all, "Private_Dirty") + kb(all, "Swap")), pss: Math.round(kb(all, "Pss")), peak: Math.round(kb(status, "VmHWM")) };
}
export const threads = (pid) => readdirSync(`/proc/${pid}/task`).length;
export function size(dir) {
  let bytes = 0, files = 0;
  const walk = (d) => { for (const e of readdirSync(d, { withFileTypes: true })) { const p = join(d, e.name); if (e.isDirectory()) walk(p); else if (e.isFile()) { files++; bytes += lstatSync(p).blocks * 512; } } };
  walk(dir); return { mb: +(bytes / 2 ** 20).toFixed(1), files };
}
