// The platform ends an object that needs too much memory, and the program has
// 104 MB. So the largest requests and answers must fit, and larger ones get an
// error with a code.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/memory.mjs
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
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
/** Runs this in a new object, which must not end, and gives its memory. This is
 * the most that it needed at once, because a program never gives memory back. */
async function used(host, run) {
  await host.restart();
  const { number } = await host.usage();
  await run();
  const now = await host.usage();
  assert.equal(now.number, number, "the object ended");
  return now.memory;
}
function fits(memory) {
  assert(memory < MOST, mb(memory));
  return mb(memory);
}
const measured = async (host, run) => fits(await used(host, run));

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

/** An edit starts when the one before it only has its answer left, which still
 * has two of its texts. The largest texts of the new edit can also find no free
 * place of their size. So a few objects need up to 14 MB more than the others.
 * The middle of some objects stays the same, and none of them may end. */
const ROUNDS = 5;
const many = check("Many requests at once", OPEN, async (host) => {
  const notes = [];
  /** The memory of a new object with so many edits of new documents. */
  const round = async (count, size) => {
    const ids = [];
    for (let n = 0; n < count; n++) ids.push(await host.create());
    let good;
    const memory = await used(host, async () => {
      const sent = ids.map(async (id, n) => {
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
      const read = host.read(small);
      const statuses = await Promise.all(sent);
      await read;
      good = statuses.filter((status) => status === 200).length;
      assert(good > 0);
    });
    return { memory, good };
  };
  const small = await host.create();
  for (const [count, size] of [
    [10, 3.9],
    [24, 0.95],
  ]) {
    const rounds = [];
    for (let n = 0; n < ROUNDS; n++) rounds.push(await round(count, size));
    const all = rounds.map(({ memory }) => memory).toSorted((a, b) => a - b);
    const good = rounds.map((round) => round.good).join("/");
    notes.push(`${good} of ${count} with ${size} MB`);
    notes.push(`${fits(all[(ROUNDS - 1) / 2])}, at most ${mb(all.at(-1))}`);
  }
  return notes.join(", ");
});

const document = (id) => `document(identifier: "${id}") { document { state } }`;
async function query(host, query, variables, path = "/graphql") {
  const answer = await host.fetch(path, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query, variables }),
  });
  const { data, errors = [] } = await answer.json();
  const codes = new Set(errors.map((error) => error.extensions?.code));
  return { status: answer.status, data, codes: [...codes], errors };
}
/** The data of an answer without errors. */
async function data(...asked) {
  const { data, errors } = await query(...asked);
  assert.deepEqual(errors, []);
  return data;
}

const answers = check("Many large answers", OPEN, async (host) => {
  const id = await host.create();
  await host.edit(id, text("x", 3));
  const small = await host.create();
  const aliases = (count) => {
    const all = Array.from(
      { length: count },
      (_, n) => `a${n}: ${document(id)}`,
    );
    return `{ ${all.join(" ")} }`;
  };
  const whole = ({ data }) =>
    Object.values(data ?? {}).filter((a) => a !== null).length;
  const notes = [];
  const at = async (name, run) =>
    notes.push(`${name}: ${await measured(host, run)}`);
  await at("four in one", async () => {
    assert.equal(whole({ data: await data(host, aliases(4)) }), 4);
  });
  await at("eight in one", async () => {
    const answer = await query(host, aliases(8));
    assert.deepEqual(answer.codes, ["ANSWER_TOO_LARGE"]);
    assert.match(answer.errors[0].message, /20971520 bytes as JSON/);
    // How many of its fields have a value depends on the order in which they
    // run: all eight documents can be here before the first state is asked for.
    notes.push(`${whole(answer)} of eight`);
  });
  await at("ten at once", async () => {
    const all = Array.from({ length: 10 }, () => data(host, aliases(1)));
    for (const answer of await Promise.all(all))
      assert.equal(whole({ data: answer }), 1);
  });
  await at("ten times eight at once", async () => {
    const all = Array.from({ length: 10 }, () => query(host, aliases(8)));
    // Small ones go on meanwhile.
    await host.read(small);
    for (const { status, codes } of await Promise.all(all)) {
      assert.equal(status, codes.includes("SERVER_BUSY") ? 503 : 200);
      for (const code of codes)
        assert(["SERVER_BUSY", "ANSWER_TOO_LARGE"].includes(code), code);
    }
  });
  // The room is free again.
  assert.equal(whole({ data: await data(host, aliases(4)) }), 4);
  return notes.join(", ");
});

const fields = check("Many small fields", OPEN, async (host) => {
  const id = await host.create();
  const rename = { type: "RENAME_SPRINT", scope: "global" };
  for (let n = 0; n < 5; n++) {
    const actions = Array.from({ length: 200 }, (_, i) => ({
      ...rename,
      input: { name: `${n} ${i}` },
    }));
    await data(host, EDIT, { id, actions });
  }
  const many = (count, field) =>
    Array.from({ length: count }, (_, n) => `a${n}: ${field}`).join(" ");
  const operations = (fields) => `{ documentOperations(
    filter: { documentId: "${id}" }, paging: { limit: 1000 }
  ) { items { ${fields} } } }`;
  const types = (count) => `{ __schema { types { ${many(count, "name")} } } }`;
  const notes = [];
  const at = async (name, large, ...asked) => {
    const memory = await measured(host, async () => {
      const { codes, errors } = await query(host, ...asked);
      assert.deepEqual(codes, large ? ["ANSWER_TOO_LARGE"] : []);
      assert(errors.length <= 100, `${errors.length} errors`);
    });
    notes.push(`${name}: ${memory}`);
  };
  await at("100 fields", false, operations(many(100, "index")));
  await at("900 fields", true, operations(many(900, "index")));
  await at("120 objects", true, operations(many(120, "action { id }")));
  await at("a long name", true, operations(`${"n".repeat(100_000)}: index`));
  for (const path of ["/graphql", "/graphql/r"]) {
    await at(`types of ${path}`, false, types(20), {}, path);
    await at(`5,000 names of ${path}`, true, types(5000), {}, path);
  }
  return notes.join(", ");
});

const read = check("The largest document", OPEN, async (host) => {
  const id = await host.create();
  const name = "y".repeat(4 * MB - 4096);
  const notes = [];
  const at = async (kind, run) =>
    notes.push(
      `${kind}: ${await measured(host, async () => {
        const { state } = await run();
        assert.equal(state.global.name.length, name.length);
      })}`,
    );
  // An edit can also answer with all of it.
  await at("edit", async () => {
    const asks = EDIT.replace("{ id }", "{ id state }");
    const variables = { id, actions: rename(name) };
    const [done] = Object.values(await data(host, asks, variables));
    return done;
  });
  const query = `{ ${document(id)} }`;
  await at("HTTP", async () => (await data(host, query)).document.document);
  await at("SSE", async () => {
    const answer = await host.fetch("/graphql/stream", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "text/event-stream",
      },
      body: JSON.stringify({ query }),
    });
    const [, event] = (await answer.text()).match(/^data: (.*)$/m);
    return JSON.parse(event).data.document.document;
  });
  await at("WebSocket", async () => {
    const socket = await open(host);
    const next = async () => {
      const [{ data }] = await once(socket, "message");
      return JSON.parse(data);
    };
    socket.send('{"type":"connection_init"}');
    await next();
    const type = "subscribe";
    socket.send(JSON.stringify({ id: "1", type, payload: { query } }));
    const { payload } = await next();
    socket.close();
    return payload.data.document.document;
  });
  return notes.join(", ");
});

const checked = check("The check of a document", OPEN, async (host) => {
  const id = await host.create();
  for (const letter of "abc") await host.edit(id, text(letter, 2));
  const asked = `{ inspection { validateDocument(documentId: "${id}") { isConsistent } } }`;
  const memory = await measured(host, async () => {
    const all = Array.from({ length: 3 }, () => data(host, asked));
    for (const { inspection } of await Promise.all(all))
      assert.equal(inspection.validateDocument.isConsistent, true);
  });
  // The state stays small, and the history does not.
  for (const letter of "defg") await host.edit(id, text(letter, 2));
  const refused = await measured(host, async () => {
    const { codes, errors } = await query(host, asked);
    assert.deepEqual(codes, ["HISTORY_TOO_LARGE"]);
    assert.match(errors[0].message, /8388608 bytes.*ph-rs doctor/);
  });
  return `${memory}, refused: ${refused}`;
});

/** A new sync client of a drive. The result asks for its next operations. */
async function peer(host, drive) {
  const touch = async (input) => {
    const query = `mutation ($input: TouchChannelInput!) {
      touchChannel(input: $input) { success manifest } }`;
    return (await data(host, query, { input }, "/graphql/r")).touchChannel;
  };
  const channel = {
    id: randomUUID(),
    name: "peer",
    collectionId: `drive.main.${drive}`,
    filter: { documentId: [], scope: [], branch: "main" },
    sinceTimestampUtcMs: "0",
  };
  const { manifest } = await touch({ ...channel, id: randomUUID() });
  await touch({ ...channel, manifest });
  const query = `query ($channel: String!, $ack: Int!, $revision: String) {
    pollSyncEnvelopes(channelId: $channel, outboxAck: $ack, outboxLatest: $ack, manifestRevision: $revision) {
      envelopes { operations { operation { index action { type input } } context { documentId ordinal } } } } }`;
  return async (ack) => {
    const asked = { channel: channel.id, revision: manifest.revision, ack };
    const answer = await data(host, query, asked, "/graphql/r");
    const { envelopes } = answer.pollSyncEnvelopes;
    return envelopes.flatMap((envelope) => envelope.operations);
  };
}

const rows = check("The rows of a new sync client", OPEN, async (host) => {
  const drive = await host.drive();
  const count = 100;
  for (let n = 0; n < count; n++) await host.create({ parent: drive });
  const poll = await peer(host, drive);
  const before = await host.usage();
  assert.equal((await poll(0)).length, 128);
  const read = (await host.usage()).read - before.read;
  // They grow with the documents of the drive, and not with their square.
  assert(read < 50 * count, `${read} rows`);
  return `${read} rows for a drive with ${count} documents`;
});

const lists = check("Lists of large documents", OPEN, async (host) => {
  const drive = await host.drive();
  const first = await host.create({ parent: drive });
  const count = 12;
  const names = Array.from({ length: count }, (_, n) =>
    String.fromCharCode(97 + n).repeat(2 * MB),
  );
  for (const name of names) await host.edit(first, name);
  const others = [];
  for (const name of names) {
    others.push(await host.create());
    await host.edit(others.at(-1), name);
  }
  const notes = [];
  /** Follows the cursors, and gives all items and the number of pages. */
  const follow = async (query, variables) => {
    const all = [];
    for (let cursor = null, pages = 1; ; pages++) {
      const answer = await data(host, query, { ...variables, cursor });
      const [page] = Object.values(answer);
      assert(page.items.length > 0);
      all.push(...page.items);
      if (!page.hasNextPage) return { all, pages };
      cursor = page.cursor;
    }
  };
  const documents = await measured(host, async () => {
    const { all, pages } = await follow(`query ($cursor: String) {
      findDocuments(search: { type: "lab/sprint" }, paging: { cursor: $cursor, limit: 20 }) {
        items { id state } hasNextPage cursor } }`);
    const ids = all.map((doc) => doc.id);
    assert.deepEqual(ids.toSorted(), [first, ...others].toSorted());
    notes.push(`${pages} pages of documents`);
  });
  const operations = await measured(host, async () => {
    const { all, pages } = await follow(
      `query ($id: String!, $cursor: String) {
        documentOperations(filter: { documentId: $id, scopes: ["global"] }, paging: { cursor: $cursor }) {
          items { index action { input } } hasNextPage cursor } }`,
      { id: first },
    );
    const sent = all.map(({ action }) => action.input.name[0]).join("");
    assert.equal(sent, names.map((name) => name[0]).join(""));
    notes.push(`${pages} pages of operations`);
  });
  // A new peer gets all of them too.
  const sync = await measured(host, async () => {
    const poll = await peer(host, drive);
    const got = [];
    for (let ack = 0, polls = 1; ; polls++) {
      const rows = await poll(ack);
      if (!rows.length) {
        notes.push(`${polls} polls`);
        break;
      }
      got.push(...rows);
      ack = Math.max(...rows.map((row) => row.context.ordinal));
    }
    const edits = got.filter(
      ({ operation, context }) =>
        context.documentId === first &&
        operation.action.type === "RENAME_SPRINT",
    );
    const sent = edits.map(({ operation }) => operation.action.input.name[0]);
    assert.equal(sent.join(""), names.map((name) => name[0]).join(""));
  });
  return `${notes.join(", ")}: ${documents}, ${operations}, ${sync}`;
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

await Promise.all([
  largest,
  many,
  answers,
  fields,
  read,
  checked,
  rows,
  lists,
  renewed,
]);
finish();
