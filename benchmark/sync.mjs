// The same client (ph-rs sync) downloads the same collection from each server.
import { start, cpu, sleep, RUST } from "./server.mjs"; import { body } from "./load.mjs"; import { execFileSync } from "node:child_process"; import { writeFileSync, mkdirSync } from "node:fs";
const target = process.argv[2], n = Number(process.argv[3] ?? 200), port = 4980, at = Date.now(), dir = `${import.meta.dirname}/work/sync-${target}-${at}`;
const s = await start(target, port, dir); const must = async (b) => { const r = await s.send(b); if (r.bad) throw new Error(r.text.slice(0, 400)); return JSON.parse(r.text).data; };
const drive = (await must(body("drive"))).createEmptyDocument.id; const docs = [];
for (let i = 0; i < n; i++) docs.push((await must(body("create", [0], [drive]))).createEmptyDocument.id);
for (const d of docs) await must(body("edit", [d], [drive], 0, 10));
await sleep(2000); const out = { target, documents: n, operations: n * 12, runs: [] };
for (let i = 0; i < 5; i++) { const own = `${dir}/client-${i}`, file = `${dir}/client-${i}.json`; writeFileSync(file, JSON.stringify({ dataDir: own, systemModels: true, documentDrive: true }));
  const c = cpu(s.pid), t = performance.now(); let text, applied = 0, calls = 0;
  // A server may fill a new channel after its first answer: ask again until everything is there.
  while (applied < n * 13 + 2 && performance.now() - t < 60000) { calls++; try { text = execFileSync(RUST.replace("ph-switchboard", "ph-rs"), ["sync", `http://127.0.0.1:${port}/graphql/r`, drive, "--channel", `bench-${at}-${i}`, "--config", file], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }); applied += JSON.parse(text).result.applied; } catch (e) { text = `FAILED ${e.stderr?.slice(0, 600)}`; break; } }
  out.runs.push({ calls, applied, ms: Math.round(performance.now() - t), serverCpuMs: Math.round((cpu(s.pid) - c) * 1000) }); if (i === 0) { out.report = text.slice(0, 900); console.log(text.slice(0, 900)); if (text.startsWith("FAILED")) break; } }
await s.stop(); mkdirSync(`${import.meta.dirname}/results`, { recursive: true }); writeFileSync(`${import.meta.dirname}/results/${process.argv[4] ?? `sync-${target}`}.json`, JSON.stringify(out, null, 1)); console.log(target, JSON.stringify(out.runs));
