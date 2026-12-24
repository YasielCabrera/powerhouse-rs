// A TypeScript server that cannot apply the edits of one document stops only
// that document for a Rust client. The others go on, and the client continues
// with the document by itself after somebody repairs it on the server.
import assert from "node:assert/strict";
import { equivalent, rust, until } from "./mesh-peer.mjs";
import { startServer } from "./server.ts";

const ts = await startServer();
const native = await rust();
const other = await rust();
// Break the times of the edits of these documents when the server loads them.
// The server then stores a real failure, and a later attempt can succeed.
const broken = new Set();
const reactor = ts.syncManager.reactor;
const load = reactor.loadBatch.bind(reactor);
const received = [];
reactor.loadBatch = (request, ...rest) => {
  const jobs = request.jobs.map((job) => {
    received.push(...job.operations.map((operation) => operation.id));
    if (!broken.has(job.documentId)) return job;
    const operations = job.operations.map((operation) => ({
      ...operation,
      timestampUtcMs: "broken",
    }));
    return { ...job, operations };
  });
  return load({ ...request, jobs }, ...rest);
};

const exchange = (node, id, fields = {}) =>
  node.call("sync", {
    peer: { id, url: ts.url, drive: ts.driveId },
    limit: 24,
    ...fields,
  });
const office = () => exchange(native, "office");
const home = () => exchange(other, "home");
const channel = (id) => ts.syncManager.getById(id).channel;
const letters = (id) => channel(id).deadLetter.items;
const requeue = (letter) =>
  ts.syncManager.requeueDeadLetter(letter.remoteName, letter.id);
const goal = (node, id, text) => node.apply(id, "SET_GOAL", { goal: text });
const task = (node, id, name) =>
  node.apply(id, "ADD_TASK", { id: name, title: name });
const same = (node, id, label) => until(() => equivalent(ts, node, id), label);
/** How often the server got the newest edit of a document. */
async function arrivals(node, id) {
  const { operations } = await node.get(id);
  return received.filter((known) => known === operations.at(-1)).length;
}

try {
  const plan = (await ts.create("lab/sprint")).header.id;
  const stopped = (await ts.create("lab/sprint")).header.id;
  await office();
  await home();

  // The server refuses edits in two scopes of the document.
  broken.add(stopped);
  await task(native, stopped, "refused");
  const child = await native.create("lab/sprint", "Child", stopped);
  await goal(native, plan, "Next to the refusal");
  await office();
  await until(() => assert.equal(letters("office").length, 2), "two failures");
  assert.deepEqual(
    letters("office")
      .flatMap((letter) => letter.scopes)
      .toSorted(),
    ["document", "global"],
  );
  await office();
  await same(native, plan, "the edit next to the refusal");
  console.log("PASS  A refusal in two scopes stops one document");

  // Another client edits the document. The server gives it no reason, and
  // confirms nothing that this client sends later.
  await task(other, stopped, "held");
  await goal(other, plan, "From the other client");
  assert.equal((await home()).deadLetters, 1);
  assert.equal(letters("home").length, 0);
  for (const text of ["Second", "Third"]) {
    await goal(other, plan, text);
    const started = Date.now();
    await home();
    assert(Date.now() - started < 7000, "the client waited again");
    await same(other, plan, "an edit after the stop");
    assert.equal(await arrivals(other, plan), 1);
  }
  console.log("PASS  A client continues without a confirmation");

  // Somebody repairs one of the two failures. The other one still stops the
  // document, and the server takes its earlier confirmations back.
  broken.clear();
  const [first, second] = letters("office");
  await requeue(first);
  for (const text of ["Fourth", "Fifth"]) {
    await office();
    await goal(native, plan, text);
    await office();
    await same(native, plan, "an edit after half a repair");
    assert.equal(await arrivals(native, plan), 1);
  }
  console.log("PASS  Half a repair does not stop the channel");

  await requeue(second);
  await until(async () => {
    const [here, there] = [await office(), await home()];
    assert.deepEqual([here.pending, here.deadLetters], [0, 0]);
    assert.deepEqual([there.pending, there.deadLetters], [0, 0]);
    for (const node of [native, other]) {
      await equivalent(ts, node, stopped);
      await equivalent(ts, node, plan);
    }
  }, "the repaired document");
  const { tasks } = (await native.get(stopped)).state;
  assert.deepEqual(tasks.map(({ id }) => id).toSorted(), ["held", "refused"]);
  await equivalent(ts, native, child);
  console.log("PASS  Both clients continue by themselves after the repair");

  // The server misses the beginning of a document, so later edits can repair
  // this failure. The client does not wait for a confirmation of it.
  ts.module.executorManager.deferredJobs.ttlMs = 100;
  const early = await native.create("lab/sprint", "Early");
  const since = Date.now() + 1;
  await until(() => assert(Date.now() > since), "a later time");
  await native.call("create", {
    type: "lab/sprint",
    name: "Linked",
    parent: early,
  });
  await task(native, early, "without a beginning");
  await native.call("link", { id: ts.driveId, target: early });
  const partial = () => exchange(native, "partial", { since });
  const started = Date.now();
  const result = await partial();
  assert(Date.now() - started < 7000, "the client waited");
  assert(result.deadLetters > 0);
  const types = letters("partial").map(({ error }) => error.errorType);
  assert.deepEqual([...new Set(types)], ["MISSING_OPERATIONS"]);
  await goal(native, plan, "After the missing beginning");
  await partial();
  await same(native, plan, "an edit after the missing beginning");
  console.log("PASS  A failure that can be repaired does not stop the channel");

  // The other channel brings the beginning, and the repair does the rest.
  await office();
  for (const letter of [...letters("partial")]) await requeue(letter);
  await until(async () => {
    const { pending, deadLetters } = await partial();
    assert.deepEqual([pending, deadLetters], [0, 0]);
    await equivalent(ts, native, early);
  }, "the document with its beginning");
  console.log("PASS  The document continues with its beginning");
} finally {
  await native.close();
  await other.close();
  await ts.close();
}
process.exit(0);
