// The platform ends an object that needs too much memory, and the program has
// 104 MB. So the largest requests must fit, and larger ones get an answer.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/memory.mjs
import assert from "node:assert/strict";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import { check, EDIT, finish, OPEN, rename, until } from "./harness.mjs";

const MB = 2 ** 20;
const mb = (bytes) => Math.round(bytes / MB) + " MB";
/** A platform with 128 MB also needs some for JavaScript. */
const MOST = 90 * MB;
const text = (letter, size) => letter.repeat(size * MB);
const goal = (goal) => [{ type: "SET_GOAL", scope: "global", input: { goal } }];

async function send(host, body, caller = 1) {
  const answer = await host.fetch("/graphql", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "cf-connecting-ip": `10.0.0.${caller}`,
    },
    body: JSON.stringify(body),
  });
  const said = await answer.json();
  const [error] = said.errors ?? [];
  const code = error?.extensions?.code;
  assert.equal(answer.headers.has("retry-after"), answer.status === 503);
  return { status: answer.status, code, message: error?.message ?? "" };
}
const edit = (host, id, actions, caller) =>
  send(host, { query: EDIT, variables: { id, actions } }, caller);
async function open(host) {
  const url = host.server.url.replace("http", "ws");
  const path = "/graphql/subscriptions";
  const socket = new WebSocket(url + path, "graphql-transport-ws");
  await once(socket, "open");
  return socket;
}
/** Runs this in a new object, which must not end, and gives its memory. */
async function measured(host, run) {
  await host.restart();
  const { number } = await host.usage();
  await run();
  const now = await host.usage();
  assert.equal(now.number, number, "the object ended");
  assert(now.memory < MOST, mb(now.memory));
  return mb(now.memory);
}

const largest = check("The largest edits", OPEN, async (host) => {
  const id = await host.create();
  const accepted = (actions) => async () => {
    const { status, message } = await edit(host, id, actions);
    assert.deepEqual([status, message], [200, ""]);
  };
  const refused = (actions, status, reason) => async () => {
    const said = await edit(host, id, actions);
    assert.equal(said.status, status);
    assert.match(said.message, reason);
  };
  const objects = (count) => {
    const [action] = goal("g");
    action.input.more = Array(count).fill({ a: 1 });
    return [action];
  };
  const notes = {
    first: await measured(host, accepted(rename(text("a", 3.9)))),
    next: await measured(
      host,
      refused(goal(text("b", 3.9)), 200, /beside a state .*maxStateBytes/),
    ),
    state: await measured(
      host,
      refused(goal(text("b", 1.9)), 200, /state .* would have .*maxStateBytes/),
    ),
    small: await measured(host, accepted(goal("small"))),
    objects: await measured(host, accepted(objects(5500))),
  };
  await refused(rename(text("c", 4.1)), 413, /larger than 4194304 bytes/)();
  await refused(objects(20_000), 413, /needs too much memory/)();
  const actions = Array(2049).fill(goal("g")[0]);
  await refused(actions, 200, /maxActions is 2048/)();
  // A socket has the same limit.
  const socket = await open(host);
  socket.send(
    JSON.stringify({ type: "ping", payload: Array(200_000).fill(1) }),
  );
  assert.equal((await once(socket, "close"))[0].code, 1009);
  assert.equal((await host.read(id)).name.length, Math.floor(3.9 * MB));
  return JSON.stringify(notes);
});

const many = check("Many requests at once", OPEN, async (host) => {
  const ids = [];
  for (let n = 0; n < 24; n++) ids.push(await host.create());
  const notes = [];
  for (const [count, size] of [
    [10, 3.9],
    [24, 0.95],
  ]) {
    const memory = await measured(host, async () => {
      const sent = ids.slice(0, count).map(async (id, n) => {
        const { status, code } = await edit(
          host,
          id,
          rename(text("d", size)),
          n,
        );
        if (status !== 200)
          assert.deepEqual([status, code], [503, "SERVER_BUSY"]);
        return status;
      });
      // Small ones go on meanwhile.
      const read = host.read(ids[23]);
      const statuses = await Promise.all(sent);
      await read;
      const good = statuses.filter((status) => status === 200).length;
      assert(good > 0);
      notes.push(`${good} of ${count} with ${size} MB`);
    });
    notes.push(memory);
  }
  return notes.join(", ");
});

const TOKEN = "token-of-this-test-".padEnd(40, "x");
const renew = async (host) => {
  const id = await host.create();
  await host.edit(id, "x".repeat(3 * MB));
  const { number } = await host.usage();
  // This client reads its answer slowly, which is larger than all buffers on
  // the way. The program is still small when the answer begins.
  const one = `document(identifier: "${id}") { document { state } }`;
  const count = 4;
  const query = Array.from({ length: count }, (_, n) => `a${n}: ${one}`);
  const answer = await host.fetch("/graphql", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query: `{ ${query.join(" ")} }` }),
  });
  assert(answer.headers.get("content-length") > count * 3 * MB);
  const socket = await open(host);
  await host.fetch("/test/grow");
  assert((await host.usage()).memory > 80 * MB);
  // The new start must not cut off the socket.
  await sleep(2500);
  assert.equal((await host.usage()).number, number);
  socket.close();
  const left = async () => !(await host.usage()).sockets;
  await until("the end of the socket", left);
  // Nor the answer.
  await sleep(2500);
  assert.equal((await host.usage()).number, number);
  const { data } = await answer.json();
  const names = Object.values(data).map((a) => a.document.state.global.name);
  assert.deepEqual(
    names.map((name) => name.length),
    Array(count).fill(3 * MB),
  );

  // The end of the object can meet a question, which then has to come again.
  const again = async () => {
    const answer = await host.fetch("/test/usage");
    const usage = await answer.json();
    if (answer.status === 503)
      assert.equal(usage.errors[0].extensions.code, "SERVER_RESTARTED");
    return usage.number > number;
  };
  await until("a new start", again);
  const { memory } = await host.usage();
  assert(memory < 80 * MB, mb(memory));
  await host.edit(id, "After it");
  assert.equal((await host.read(id)).name, "After it");
  const log = host.server.log();
  assert.match(log, /The server starts again, because it holds \d+ MB/);
  // This is no crash.
  assert(!log.includes("The server ended"), log);
  const headers = { authorization: `Bearer ${TOKEN}` };
  const metrics = await (await host.fetch("/metrics", { headers })).text();
  assert.match(metrics, /^powerhouse_memory_restarts_total 1\.0$/m);
  assert.match(metrics, /^powerhouse_careful 0\.0$/m);
};
const renewed = check("The object gives memory back", OPEN, renew, {
  PH_METRICS_TOKEN: TOKEN,
});

await Promise.all([largest, many, renewed]);
finish();
