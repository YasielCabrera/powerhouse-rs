// Load generator in threads. Each client has one connection and sends the next
// request as soon as the last one ended (closed loop), or at a fixed rate.
import http from "node:http";
import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
export const act = (type, input, scope = "global") => ({
  id: crypto.randomUUID(), type, input, scope, timestampUtcMs: new Date().toISOString(),
});
const Q = {
  read: "query($d:String!){document(idOrSlug:$d){document{id name documentType state lastModifiedAtUtcIso}}}",
  list: 'query($d:String!){documentOutgoingRelationships(sourceIdOrSlug:$d,relationshipType:"drive/child",paging:{limit:50}){items{id name documentType}}}',
  nodes: "query($d:ID!){driveNodes(driveId:$d,paging:{limit:50}){results{__typename ... on DriveFileNode{id name documentType}}}}",
  find: 'query{findDocuments(search:{type:"powerhouse/document-drive"},paging:{limit:20}){items{id name documentType}}}',
  ops: "query($d:String!){documentOperations(filter:{documentId:$d},paging:{limit:50}){items{index hash timestampUtcMs}}}",
  edit: "mutation($d:String!,$a:[ActionInput!]!){execute(documentIdOrSlug:$d,actions:$a){id revisionsList{scope revision}}}",
  create: 'mutation($p:String){createEmptyDocument(documentType:"powerhouse/document-drive",parentIdOrSlug:$p){id}}',
  drive: 'mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}',
};
let count = 0;
export function body(kind, docs = [0], drives = [0], i = 0, size = 1) {
  const doc = docs[i % docs.length], drive = drives[i % drives.length];
  switch (kind) {
    case "read": case "ops": return { query: Q[kind], variables: { d: doc } };
    case "list": case "nodes": return { query: Q[kind], variables: { d: drive } };
    case "find": case "drive": return { query: Q[kind] };
    case "create": return { query: Q.create, variables: { p: drive } };
    case "edit": return { query: Q.edit, variables: { d: doc, a: Array.from({ length: size }, () => act("SET_DRIVE_NAME", { name: `name ${count++} ${i}` })) } };
  }
}
export function client(port) {
  const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
  return (value) => new Promise((done, fail) => {
    const data = JSON.stringify(value);
    const began = performance.now();
    const request = http.request({ port, host: "127.0.0.1", path: "/graphql", method: "POST", agent, headers: { "content-type": "application/json", "content-length": Buffer.byteLength(data) } }, (answer) => {
      const parts = [];
      answer.on("data", (part) => parts.push(part));
      answer.on("end", () => {
        const text = Buffer.concat(parts).toString();
        done({ ms: performance.now() - began, text, bad: answer.statusCode !== 200 || text.startsWith('{"errors"') || text.includes('"errors":[') });
      });
      answer.on("error", fail);
    });
    request.on("error", fail);
    request.end(data);
  });
}
if (!isMainThread && workerData?.bench) {
  const { port, kind, docs, drives, clients, seconds, first, step, size, rate } = workerData;
  const times = []; let errors = 0, example;
  const end = performance.now() + seconds * 1000;
  await Promise.all(Array.from({ length: clients }, async (_, c) => {
    const send = client(port);
    let i = first + c, next = performance.now() + (rate ? Math.random() * 1000 * clients / rate : 0);
    while (performance.now() < end) {
      if (rate) {
        const wait = next - performance.now();
        if (wait > 0) await new Promise((r) => setTimeout(r, wait));
        next += 1000 * clients / rate;
        if (performance.now() >= end) break;
      }
      try {
        const r = await send(body(kind, docs, drives, i, size));
        if (r.bad) { errors++; example ??= r.text.slice(0, 300); } else times.push(r.ms);
      } catch (error) { errors++; example ??= String(error); }
      i += step;
    }
  }));
  parentPort.postMessage({ times, errors, example });
}
export function stats(times) {
  const s = Float64Array.from(times).sort();
  const p = (q) => (s.length ? +s[Math.min(s.length - 1, Math.floor(q * s.length))].toFixed(2) : null);
  return { n: s.length, p50: p(0.5), p95: p(0.95), p99: p(0.99), max: p(1) };
}
export async function load({ port, kind, docs, drives, clients, seconds, size = 1, rate = 0 }) {
  const threads = Math.min(clients, 3), began = performance.now(), cpu = process.cpuUsage();
  const parts = await Promise.all(Array.from({ length: threads }, (_, t) => new Promise((done, fail) => {
    const own = Math.floor(clients / threads) + (t < clients % threads ? 1 : 0);
    const w = new Worker(new URL(import.meta.url), { workerData: { bench: true, port, kind, docs, drives, clients: own, seconds, first: t * 97, step: clients, size, rate: rate * own / clients } });
    w.once("message", done); w.once("error", fail);
  })));
  const took = (performance.now() - began) / 1000, used = process.cpuUsage(cpu);
  const times = parts.flatMap((p) => p.times);
  return { ...stats(times), perSecond: +(times.length / took).toFixed(1), errors: parts.reduce((n, p) => n + p.errors, 0), example: parts.find((p) => p.example)?.example, generatorCores: +((used.user + used.system) / 1e6 / took).toFixed(2), took: +took.toFixed(2) };
}
