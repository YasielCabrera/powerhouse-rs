// node scale.mjs <ts|rust> [documents] : the same number of documents in both, each with 3 edits.
import { start, memory, cpu, size, sleep } from "./server.mjs"; import { body, load, client } from "./load.mjs"; import { writeFileSync, mkdirSync } from "node:fs";
const target = process.argv[2], DOCS = Number(process.argv[3] ?? 5000), port = 4970, name = process.argv[4] ?? `scale-${target}`, dir = `${import.meta.dirname}/work/${name}-${Date.now()}`;
let s = await start(target, port, dir); const out = { target, docs: DOCS, steps: [] }; await sleep(3000);
const must = async (b) => { const r = await s.send(b); if (r.bad) throw new Error(r.text.slice(0, 400)); return JSON.parse(r.text).data; };
const drives = []; for (let i = 0; i < DOCS / 100; i++) drives.push((await must(body("drive"))).createEmptyDocument.id);
const docs = []; const each = async (n, work) => { let i = 0; await Promise.all(Array.from({ length: 16 }, async () => { const send = client(port); while (i < n) await work(i++, send); })); };
out.disk0 = size(dir);
for (let from = 0; from < DOCS; from += DOCS / 5) { const t = performance.now(), c = cpu(s.pid); await each(DOCS / 5, async (k, send) => { const r = await send(body("create", [0], drives, from + k)); if (r.bad) throw new Error(r.text.slice(0, 300)); docs[from + k] = JSON.parse(r.text).data.createEmptyDocument.id; });
  const took = (performance.now() - t) / 1000; out.steps.push({ documents: from + DOCS / 5, perSecond: +(DOCS / 5 / took).toFixed(1), cpuMs: +((cpu(s.pid) - c) * 1000 / (DOCS / 5)).toFixed(2), ...memory(s.pid) }); console.log(name, JSON.stringify(out.steps.at(-1))); }
{ const t = performance.now(); await each(DOCS, async (k, send) => { const r = await send(body("edit", docs, drives, k, 3)); if (r.bad) throw new Error(r.text.slice(0, 300)); }); out.editRequestsPerSecond = +(DOCS / ((performance.now() - t) / 1000)).toFixed(1); }
await sleep(10000); out.memory = memory(s.pid); out.disk = size(dir);
const measure = async () => { const r = {}; for (const kind of ["read", "list", "nodes", "find", "ops", "edit"]) r[kind] = await load({ port, kind, docs, drives, clients: 1, seconds: 4 }); return r; };
out.warm = await measure(); await s.stop(); out.diskStopped = size(dir);
s = await start(target, port, dir); out.restart = Math.round(s.ready); await sleep(5000); out.memoryRestarted = memory(s.pid); out.cold = await measure(); out.memoryEnd = memory(s.pid); await s.stop();
mkdirSync(`${import.meta.dirname}/results`, { recursive: true }); writeFileSync(`${import.meta.dirname}/results/${name}.json`, JSON.stringify(out, null, 1)); console.log(name, JSON.stringify(out));
