// node bench.mjs <ts|rust> <name> [--pg URL] [--quick]
// One round: one server with an empty store, every scenario once.
import { loadavg } from "node:os";
import { writeFileSync, mkdirSync } from "node:fs";
import { parseArgs } from "node:util";
import { execFileSync } from "node:child_process";
import { start, memory, cpu, threads, size, sleep } from "./server.mjs";
import { body, load, stats, client } from "./load.mjs";
const { values: o, positionals: [target, name] } = parseArgs({ allowPositionals: true, options: { pg: { type: "string" }, quick: { type: "boolean" }, port: { type: "string", default: "4960" }, root: { type: "string", default: `${import.meta.dirname}/work` } } });
const quick = o.quick, S = quick ? 1 : 5, DOCS = quick ? 60 : 500, DRIVES = 10, HISTORY = quick ? 300 : 2000;
const dir = `${o.root}/${name}`, port = Number(o.port);
const out = { target, name, pg: !!o.pg, when: new Date().toISOString(), loadBefore: loadavg()[0], phases: {} };
const pgCpu = () => { if (!o.pg) return 0; try { const t = execFileSync("docker", ["exec", "reactor-postgres", "cat", "/sys/fs/cgroup/cpu.stat"], { encoding: "utf8" }); return Number(/usage_usec (\d+)/.exec(t)[1]) / 1e6; } catch { return 0; } };
let s = await start(target, port, dir, { pg: o.pg });
out.firstStart = Math.round(s.ready); out.threads = threads(s.pid); out.cpuAtStart = cpu(s.pid);
const must = async (b) => { const r = await s.send(b); if (r.bad) throw new Error(r.text.slice(0, 500)); return JSON.parse(r.text).data; };
// Runs one part and records what the server used for it.
async function part(key, work) {
  const c = cpu(s.pid), p = pgCpu(), t = performance.now(), r = await work(), took = (performance.now() - t) / 1000, used = cpu(s.pid) - c;
  const pgUsed = pgCpu() - p, n = r.n ?? 0;
  out.phases[key] = { ...r, cores: +(used / took).toFixed(2), cpuMs: n ? +(used * 1000 / n).toFixed(3) : undefined, ...(o.pg && { pgCores: +(pgUsed / took).toFixed(2), pgCpuMs: n ? +(pgUsed * 1000 / n).toFixed(3) : undefined }), footprint: memory(s.pid).footprint, load: +loadavg()[0].toFixed(1) };
  console.log(name, key, JSON.stringify(out.phases[key]));
}
await sleep(quick ? 1000 : 8000);
out.idleEmpty = memory(s.pid);
{ const c = cpu(s.pid), w = quick ? 2 : 10; await sleep(w * 1000); out.idleCpuPercent = +((cpu(s.pid) - c) / w * 100).toFixed(2); }
// Documents: a fixed number, so that memory and disk can be compared.
const drives = []; for (let i = 0; i < DRIVES; i++) drives.push((await must(body("drive"))).createEmptyDocument.id);
const docs = [];
await part("create, 8 clients", async () => {
  let i = 0; const times = [], t = performance.now();
  await Promise.all(Array.from({ length: 8 }, async () => { const send = client(port); while (i < DOCS) { const k = i++; const r = await send(body("create", [0], drives, k)); if (r.bad) throw new Error(r.text.slice(0, 400)); times.push(r.ms); docs[k] = JSON.parse(r.text).data.createEmptyDocument.id; } }));
  return { ...stats(times), perSecond: +(DOCS / ((performance.now() - t) / 1000)).toFixed(1), errors: 0 };
});
await sleep(quick ? 500 : 5000);
out.withDocuments = memory(s.pid);
const go = (kind, clients, more = {}) => part(more.key ?? `${kind}, ${clients} client${clients > 1 ? "s" : ""}`, () => load({ port, kind, docs: more.docs ?? docs, drives, clients, seconds: S, ...more }));
for (const kind of ["read", "list", "nodes", "find", "ops", "edit"]) await go(kind, 1);
for (const c of [16, 64]) await go("read", c);
await go("list", 16); await go("nodes", 16); await go("find", 16);
for (const c of [16, 64]) await go("edit", c);
{ // The server has to have every edit that it confirmed.
  // Both protocols may write an edit again behind a later one, so count its action once.
  const stored = async () => { const ids = new Set(); let c = null; do { const p = (await must({ query: 'query($d:String!,$c:String){documentOperations(filter:{documentId:$d,scopes:["global"]},paging:{limit:500,cursor:$c}){items{action{id}} cursor hasNextPage}}', variables: { d: docs[0], c } })).documentOperations; for (const i of p.items) ids.add(i.action.id); c = p.hasNextPage ? p.cursor : null; } while (c); return ids.size; };
  const before = await stored(); await go("edit", 16, { key: "edit one document, 16 clients", docs: [docs[0]] });
  out.confirmed = { sent: out.phases["edit one document, 16 clients"].n, stored: await stored() - before };
}
await go("edit", 4, { key: "batch of 100 edits, 4 clients", size: 100 });
// The same work for both, far below what either can do: the CPU for it.
await part("steady: 40 requests per second", async () => {
  const w = quick ? 2 : 12;
  const r = await Promise.all([load({ port, kind: "read", docs, drives, clients: 4, seconds: w, rate: 20 }), load({ port, kind: "nodes", docs, drives, clients: 2, seconds: w, rate: 10 }), load({ port, kind: "edit", docs, drives, clients: 2, seconds: w, rate: 10 })]);
  return { n: r[0].n + r[1].n + r[2].n, errors: r[0].errors + r[1].errors + r[2].errors, read: r[0], nodes: r[1], edit: r[2] };
});
// Live updates: from sending an edit until every subscriber has it.
await part("live updates, 50 subscribers", async () => {
  const sockets = [], waiting = new Map(), first = [], last = [], own = [];
  await Promise.all(Array.from({ length: 50 }, () => new Promise((done, fail) => {
    const w = new WebSocket(`ws://127.0.0.1:${port}/graphql/subscriptions`, "graphql-transport-ws"); sockets.push(w);
    w.onopen = () => w.send(JSON.stringify({ type: "connection_init", payload: {} }));
    w.onerror = () => fail(new Error("WebSocket"));
    w.onmessage = ({ data }) => { const m = JSON.parse(data);
      if (m.type === "connection_ack") { w.send(JSON.stringify({ id: "1", type: "subscribe", payload: { query: 'subscription{documentChanges(search:{type:"powerhouse/document-drive"}){type documents{id name state}}}' } })); setTimeout(done, 500); }
      else if (m.type === "ping") w.send('{"type":"pong"}');
      else if (m.type === "error") fail(new Error(data.slice(0, 400)));
      else if (m.type === "next") { const text = m.payload?.data?.documentChanges?.documents?.[0]?.state?.global?.name; const e = waiting.get(text); if (e && !e.seen.has(w)) { const ms = performance.now() - e.t; e.seen.add(w); if (e.seen.size === 1) first.push(ms); if (e.seen.size === 50) { last.push(ms); e.done(); } } } };
  })));
  const rounds = quick ? 5 : 60; let missed = 0;
  for (let i = 0; i < rounds; i++) {
    const b = body("edit", docs, drives, i); const text = b.variables.a[0].input.name = `live ${i}`;
    let done; const all = new Promise((r) => { done = r; }); waiting.set(text, { t: performance.now(), seen: new Set(), done });
    const r = await s.send(b); own.push(r.ms);
    await Promise.race([all, sleep(5000).then(() => { if (waiting.get(text).seen.size < 50) missed++; })]);
    await sleep(40);
  }
  for (const w of sockets) w.close();
  return { n: last.length, missed, answer: stats(own), first: stats(first), last: stats(last) };
});
// One document with a long history.
const long = (await must(body("create", [0], drives, 0))).createEmptyDocument.id;
await part(`history: ${HISTORY} edits in batches of 100`, async () => { const times = []; for (let i = 0; i < HISTORY / 100; i++) { const r = await s.send(body("edit", [long], drives, i, 100)); if (r.bad) throw new Error(r.text.slice(0, 300)); times.push(r.ms); } return stats(times); });
await sleep(quick ? 1000 : 20000);
out.afterLoad = memory(s.pid); out.threadsAfter = threads(s.pid); out.disk = size(dir);
out.stop = Math.round(await s.stop()); out.diskStopped = size(dir);
// Starts with the data of the load, and reads that the server has to make from the store.
out.restarts = []; out.coldReads = []; out.longRead = [];
for (let i = 0; i < (quick ? 1 : 3); i++) {
  s = await start(target, port, dir, { pg: o.pg }); out.restarts.push(Math.round(s.ready));
  out.longRead.push(+(await s.send(body("read", [long]))).ms.toFixed(1)); out.coldReads.push(+(await s.send(body("read", [docs[i + 1]]))).ms.toFixed(1));
  if (i === 0) { const name = (await must(body("read", [long]))).document.document.state.global.name; out.longName = name; await sleep(quick ? 1000 : 8000); out.idleRestarted = memory(s.pid); }
  await s.stop();
}
out.loadAfter = loadavg()[0];
mkdirSync(`${import.meta.dirname}/results`, { recursive: true });
writeFileSync(`${import.meta.dirname}/results/${name}.json`, JSON.stringify(out, null, 1));
console.log(name, "done", JSON.stringify({ ...out, phases: undefined }));
