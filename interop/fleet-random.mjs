// Random work on a fleet while its servers are killed: edits, permissions, a
// package and subscriptions. A model says what the answers allow, and at the
// end each server must agree with it and with the others.
//   node interop/fleet-random.mjs [--runs 1] [--seed N] [--work 240]
//     [--pooler pgbouncer|stand-in]
// A run has the seed of the one before it plus one. The same seed gives similar
// work and not the same, because the order of the answers is not in it.
import assert from "node:assert/strict";
import { randomInt } from "node:crypto";
import { parseArgs } from "node:util";
import WebSocket from "ws";
import { archive } from "./archive.mjs";
import { CREATE, EDIT, LATER, rename, start, until } from "./target.mjs";

const { values } = parseArgs({
  options: {
    runs: { type: "string", default: "1" },
    seed: { type: "string" },
    work: { type: "string", default: "240" },
    pooler: { type: "string" },
  },
});
if (values.pooler) process.env.PH_TEST_POOLER = values.pooler;
const LANES = 6;
const KILLS = 8;
/** Seconds until the fleet must have recovered from a kill. */
const PATIENCE = 60;

/** Numbers from 0 to 1 that depend only on the seed (mulberry32). */
function numbers(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = Math.imul(state ^ (state >>> 15), state | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 2 ** 32;
  };
}
const pick = (random, list) => list[Math.floor(random() * list.length)];

const NOTES = archive(
  "@team/notes",
  {
    "code.mjs": `export const Notes = () => ({
      name: "notes",
      sdl: "type Query { note: String! }",
      resolvers: { Query: { note: () => "here" } },
    });`,
    "package.json": JSON.stringify({ version: "1.0.0" }),
  },
  {
    extensions: [
      { kind: "subgraph", path: "code.mjs", export: "Notes", options: {} },
    ],
  },
);
const NOTE = "{ note }";
const READ = `query ($id: String!) { document(identifier: $id) { document { state } } }`;
const WATCH = `subscription { documentChanges { type documents { id state } } }`;
const LIST = `query ($after: String) {
  findDocuments(search: { type: "lab/sprint" }, paging: { limit: 100, cursor: $after }) {
    items { id } cursor hasNextPage
  }
}`;
const LISTED = "{ Packages { installedPackages { name } } }";

/** The step that took the longest, for the line of the run. */
let longest;
async function timed(what, step) {
  const began = performance.now();
  try {
    return await step;
  } finally {
    const time = performance.now() - began;
    if (!(longest?.time > time)) longest = { what, time };
  }
}

/** From the end of each server until another one has its place. */
let outages = [];

/** The answer of a request, or `lost` if nobody knows what the server did. That
 * is a failure while no server ends. */
async function attempt(server, query, variables, init) {
  let answer;
  const began = performance.now();
  const lost = (reason) => {
    if (outages.some(({ end }) => end > began)) return { lost: true };
    throw Error(`no server ended, and there was no answer: ${reason}`);
  };
  try {
    const [what] = query.trim().split("\n");
    answer = await timed(what, server.ask(query, variables, init));
  } catch (error) {
    // The connection broke, or the front has no server and says so in a text.
    return lost(error);
  }
  const code = answer.errors?.[0].extensions?.code;
  const unknown = ["STORE_UNAVAILABLE", "WRITE_UNCONFIRMED"];
  if (answer.status >= 500 || unknown.includes(code))
    return lost(`${answer.status} ${JSON.stringify(answer.errors)}`);
  return { data: answer.data, code, errors: answer.errors };
}
/** Asks until a server answers. Only for what can happen twice. */
async function ask(server, query, variables, init) {
  let answer;
  await until(
    `an answer to ${query.slice(0, 80)}`,
    async () => {
      answer = await attempt(server, query, variables, init);
      return !answer.lost;
    },
    PATIENCE,
  );
  return answer;
}
const done = ({ data, errors }) => {
  assert(!errors, JSON.stringify(errors));
  return data;
};

/** How many groups of edits of one document did not touch each other and had an
 * answer to an edit of the time between `from` and `to`. An edit that nobody waited for, or without an
 * answer, is over after the next one with an answer. */
function apart(edits, from, to) {
  let groups = 0;
  let counted = false;
  let open = [];
  const waited = edits.filter((e) => e.known === "stored" && !e.later);
  for (const edit of edits) {
    const { begin } = edit;
    const over = (one) =>
      one.known === "stored" && !one.later
        ? one.end < begin
        : waited.some((e) => e.begin > one.answered && e.end < begin);
    open = open.filter((one) => !over(one));
    if (edit.known === "refused") continue;
    if (!open.length) counted = false;
    if (!counted && waited.includes(edit) && begin > from && edit.end < to) {
      counted = true;
      groups++;
    }
    open.push(edit);
  }
  return groups;
}

/** One subscription, which connects again after the end of its server. A
 * window with `sure` has the events of all edits that ended before that time,
 * and `last` is the number of its events then. */
class Subscriber {
  /** The time while one connection listens, with its events. */
  windows = [];
  over = false;
  constructor(server, token) {
    this.server = server;
    this.token = token;
    this.connect();
  }
  connect() {
    if (this.over) return;
    const url = this.server.url.replace("http", "ws");
    const socket = new WebSocket(
      `${url}/graphql/subscriptions`,
      "graphql-transport-ws",
    );
    const window = { events: [], ended: false, problem: undefined };
    this.windows.push(window);
    this.socket = socket;
    const say = (message) => socket.send(JSON.stringify(message));
    socket.on("open", () =>
      say({
        type: "connection_init",
        payload: { authorization: this.token },
      }),
    );
    socket.on("message", (data) => {
      const { type, payload } = JSON.parse(data);
      if (type === "connection_ack")
        say({ id: "a", type: "subscribe", payload: { query: WATCH } });
      if (type === "error" || payload?.errors) {
        const text = JSON.stringify(payload);
        // The server could not wait for a job of a dead one, and says so.
        if (outages.length && text.includes("SUBSCRIPTION_LAGGED")) {
          window.gap = true;
          return void socket.terminate();
        }
        window.problem = text;
      }
      if (type !== "next" || payload.errors) return;
      const time = performance.now();
      const { type: kind, documents } = payload.data.documentChanges;
      for (const { id, state } of documents)
        window.events.push({ id, kind, name: state.global?.name, time });
    });
    socket.on("error", () => {});
    socket.on("close", () => {
      window.ended = true;
      setTimeout(() => this.connect(), 50);
    });
  }
  get window() {
    return this.windows.at(-1);
  }
  close() {
    this.over = true;
    this.socket.terminate();
  }
}

async function run(seed, work) {
  const random = numbers(seed);
  const fleet = await start({
    kind: "fleet",
    settings: { node: { examples: true } },
  });
  fleet.random = numbers(seed + 0x5eed);
  const { second } = fleet.people;
  const other = { headers: { authorization: await second.token(3600) } };
  const subscribers = [];
  let running = true;
  try {
    await fleet.offer(NOTES);

    /** The documents by ID. `edits` has each name that somebody sent, and
     * `rights` what the second account may do, with the times. */
    const documents = new Map();
    let lostCreations = 0;
    const counts = {};
    const count = (what) => (counts[what] = (counts[what] ?? 0) + 1);
    const create = async (lane) => {
      const answer = await attempt(fleet, CREATE);
      if (answer.lost) return void lostCreations++;
      const { id } = done(answer).Sprint.createDocument;
      const none = { level: "none", from: performance.now(), to: Infinity };
      documents.set(id, { id, lane, edits: [], rights: [none] });
      return documents.get(id);
    };
    let names = 0;
    /** Sends one edit, and notes what is known about it. */
    const edit = async (document, { init, later = false } = {}) => {
      const name = `Edit ${++names}`;
      const entry = { name, begin: performance.now(), end: Infinity, later };
      const variables = { id: document.id, actions: rename(name) };
      const query = later ? LATER : EDIT;
      document.edits.push(entry);
      const answer = await attempt(fleet, query, variables, init);
      entry.answered = performance.now();
      if (answer.lost) {
        entry.known = "lost";
        count("edits without an answer");
      } else if (answer.code === "FORBIDDEN") entry.known = "refused";
      else {
        done(answer);
        [entry.known, entry.end] = ["stored", performance.now()];
      }
      count(later ? "async edits" : "edits");
      return entry;
    };
    const right = (document) => document.rights.at(-1);
    /** Only the lane that made a document changes who may use it. */
    const permit = async (document, level) => {
      const before = right(document);
      const begin = performance.now();
      const variables = { id: document.id, user: second.address };
      const query =
        level === "none"
          ? `mutation ($id: String!, $user: String!) {
              revokeDocumentPermission(documentIdOrSlug: $id, userAddress: $user) }`
          : `mutation ($id: String!, $user: String!) {
              grantDocumentPermission(documentIdOrSlug: $id, userAddress: $user, permission: ${level}) { permission } }`;
      // Until the answer it can be the one or the other.
      before.to = begin;
      done(await ask(fleet, query, variables));
      const now = { level, from: performance.now(), to: Infinity };
      document.rights.push(now);
      count(level === "none" ? "revokes" : "grants");
      // The answer counts on each server from now on.
      const read = await ask(fleet, READ, { id: document.id }, other);
      const seen = !read.errors && Boolean(read.data.document);
      assert.equal(seen, level !== "none", `${level}: ${JSON.stringify(read)}`);
      const { known } = await edit(document, { init: other });
      if (known !== "lost")
        assert.equal(known, level === "WRITE" ? "stored" : "refused", level);
    };
    let installed = false;
    const change = async () => {
      const field = installed
        ? `uninstallPackage(name: "@team/notes")`
        : `installPackage(name: "@team/notes") { package { name } }`;
      const wanted = !installed;
      // An answer can be lost after the change, so this looks what is there.
      await until(
        "the change of the package",
        async () => {
          const query = `mutation { Packages { ${field} } }`;
          const answer = await attempt(fleet, query);
          if (!answer.lost && !answer.errors) return true;
          const list = await attempt(fleet, LISTED);
          if (list.lost) return false;
          const { length } = done(list).Packages.installedPackages;
          return Boolean(length) === wanted;
        },
        PATIENCE,
      );
      installed = wanted;
      count(installed ? "installs" : "uninstalls");
    };

    const probes = [];
    for (const [token, init] of [
      [fleet.token, undefined],
      [fleet.token, undefined],
      [other.headers.authorization, other],
    ]) {
      const probe = await create();
      if (init) await permit(probe, "READ");
      probes.push(probe);
      subscribers.push(new Subscriber(fleet, token));
    }
    /** Waits until this subscriber listens on its present connection. The
     * server does not tell it, so this edits a document that it can see. */
    const listens = (n) =>
      until(
        `subscriber ${n} listens`,
        async () => {
          const { window } = subscribers[n];
          if (window.events.length && !window.ended) return true;
          await edit(probes[n]);
          return false;
        },
        PATIENCE,
      );
    /** Waits until the two subscribers that see everything have each event of
     * the edits that ended before now. Events are in order, so a new document
     * shows it with the event of its only edit. */
    const hear = () =>
      until(
        "the events before",
        async () => {
          await Promise.all([listens(0), listens(1)]);
          const windows = subscribers.slice(0, 2).map(({ window }) => window);
          const probe = await create();
          if (!probe) return false;
          const { begin, known } = await edit(probe);
          if (known !== "stored") return false;
          const heard = ({ events }) =>
            events.some(
              ({ id, kind }) => id === probe.id && kind === "UPDATED",
            );
          await until(
            "the event of a new document",
            () => windows.every((window) => window.ended || heard(window)),
            PATIENCE,
          );
          for (const window of windows.filter(heard))
            Object.assign(window, { sure: begin, last: window.events.length });
          return windows.every(heard);
        },
        PATIENCE * 2,
      );
    await Promise.all(subscribers.map((_, n) => listens(n)));

    let steps = 0;
    const lane = async (number) => {
      const random = numbers(seed * LANES + number);
      const own = () =>
        [...documents.values()].filter((d) => d.lane === number);
      while (!own().length) await create(number);
      for (let n = 0; n < work / LANES; n++, steps++) {
        const chance = random();
        const all = [...documents.values()].filter((d) => d.lane !== undefined);
        if (chance < 0.05) await create(number);
        else if (chance < 0.55) await edit(pick(random, all));
        else if (chance < 0.7) await edit(pick(random, all), { later: true });
        else if (chance < 0.96 || number)
          await permit(
            pick(random, own()),
            pick(random, ["READ", "WRITE", "none"]),
          );
        else await change();
      }
    };
    const kill = async () => {
      for (let n = 1; n <= KILLS; n++) {
        const share = (n - random()) / (KILLS + 1);
        await until(
          "more work",
          () => !running || steps >= share * work,
          PATIENCE * 2,
        );
        if (!running) return;
        // What a connection got is compared up to here if it ends now.
        await hear();
        const place = pick(random, fleet.places);
        const how = random() < 0.7 ? "kill" : "stop";
        const outage = { end: Infinity };
        outages.push(outage);
        await timed(`the ${how} of ${place}`, fleet.endOne(place, how));
        await timed(`the start of ${place}`, fleet.startOne(place));
        outage.end = performance.now();
        count(`ends of ${place}`);
      }
    };
    const lanes = Array.from({ length: LANES }, (_, n) => lane(n));
    const killing = kill();
    try {
      await Promise.all([...lanes, killing]);
    } finally {
      running = false;
      await Promise.allSettled([...lanes, killing]);
    }
    if (!counts.installs) await change();

    // The end of all accepted work.
    await Promise.all(subscribers.map((_, n) => listens(n)));
    // A write first ends the jobs that a dead server left for its document. So
    // after this one no edit without an answer can still arrive.
    for (const document of documents.values())
      await until(
        `the last edit of ${document.id}`,
        async () => (await edit(document)).known === "stored",
        PATIENCE,
      );
    await hear();
    const servers = fleet.each();
    assert.equal(servers.length, 3);
    const history = async (one) => {
      const all = [];
      for (const { id } of documents.values())
        all.push([id, await one.operations(id)]);
      return all;
    };
    let histories;
    await until(
      "one history on all servers",
      async () => {
        histories = await Promise.all(servers.map(history));
        const texts = histories.map((history) => JSON.stringify(history));
        return texts.every((text) => text === texts[0]);
      },
      PATIENCE,
    );

    for (const [id, operations] of histories[0]) {
      const document = documents.get(id);
      // A new action only appends, whichever server accepts it. Otherwise one
      // that has its answer already would get another index.
      const log = operations.map(({ action, index, skip }) => [
        action.scope,
        index,
        action.input.name ?? action.type,
        skip,
      ]);
      const moved = operations.some(({ skip }) => skip > 0);
      assert(!moved, `${id} has actions that moved: ${JSON.stringify(log)}`);
      const edits = operations.filter(
        ({ action }) => action.scope === "global",
      );
      const names = edits.map(({ action }) => action.input.name);
      const sent = new Map(document.edits.map((e) => [e.name, e]));
      const text = JSON.stringify(names);
      assert.equal(new Set(names).size, names.length, `${id} has two: ${text}`);
      for (const name of names) {
        assert(sent.has(name), `nobody sent ${name}`);
        assert.notEqual(sent.get(name).known, "refused", `${name} was refused`);
      }
      for (const { error, deniedReason } of edits)
        assert(!error && !deniedReason, JSON.stringify(edits));
      // One that began after the answer to another one comes after it. An edit
      // that nobody waited for can run later.
      for (const { name, known } of document.edits)
        assert(known !== "stored" || names.includes(name), `${name} is lost`);
      const kept = names
        .map((name) => sent.get(name))
        .filter((e) => e.known === "stored" && !e.later);
      let first = Infinity;
      for (const { name, begin, end } of kept.toReversed()) {
        assert(begin < first, `${name} is too late: ${text}`);
        first = Math.min(first, end);
      }
      document.last = names.at(-1);
    }

    // What each server shows to both accounts.
    const list = async (one, init) => {
      const ids = [];
      for (let after = null, more = true; more;) {
        const page = done(await attempt(one, LIST, { after }, init));
        ids.push(...page.findDocuments.items.map(({ id }) => id));
        ({ cursor: after, hasNextPage: more } = page.findDocuments);
      }
      return ids.sort();
    };
    const visible = [...documents.values()]
      .filter((document) => right(document).level !== "none")
      .map(({ id }) => id)
      .sort();
    for (const one of servers) {
      const all = await list(one);
      for (const id of documents.keys()) assert(all.includes(id), id);
      assert(all.length <= documents.size + lostCreations, "too many");
      assert.deepEqual(await list(one, other), visible);
      for (const document of documents.values()) {
        const state = await one.read(document.id);
        assert.equal(state.name, document.last ?? "");
        const { level } = right(document);
        const read = await attempt(one, READ, { id: document.id }, other);
        assert.equal(!read.errors, level !== "none", document.id);
      }
    }
    await fleet.everywhere(async (one) => {
      const { installedPackages } = (await one.query(LISTED)).Packages;
      assert.equal(installedPackages.length, installed ? 1 : 0);
      const { data, status } = await one.ask(NOTE);
      if (installed) assert.equal(data?.note, "here");
      else assert.equal(status, 400);
    });

    // The subscriptions. Each edit has an event while a connection listens, and
    // a later one never comes before it. Edits at the same moment can share one.
    let compared = 0;
    const orders = new Map();
    for (const [id, operations] of histories[0]) {
      const edits = operations.filter(
        ({ action }) => action.scope === "global",
      );
      orders.set(
        id,
        edits.map(({ action }) => action.input.name),
      );
    }
    for (const [n, { windows }] of subscribers.entries())
      for (const { problem, gap, events, sure, last } of windows) {
        assert(!problem, problem);
        if (gap) count("gaps");
        for (const [id, own] of Map.groupBy(events, ({ id }) => id)) {
          // Nobody knows the ID of a lost creation, or shared it.
          if (n < 2 && !orders.has(id)) continue;
          assert(orders.has(id), `an event of ${id}, which nobody shared`);
          const names = own.map(({ name }) => name).filter(Boolean);
          const heard = names.map((name) => orders.get(id).indexOf(name));
          const text = `subscriber ${n}, ${id}: ${heard}`;
          assert(!heard.includes(-1), text);
          const sorted = heard.toSorted((a, b) => a - b);
          assert.deepEqual(heard, sorted, text);
          const most = orders.get(id).length + 1;
          assert(own.length <= most, `${text}, more than ${most} events`);
        }
        if (n < 2) {
          if (!sure) continue;
          const [{ time: from }] = events;
          const heard = events.slice(0, last);
          for (const { id, edits } of documents.values()) {
            const least = apart(edits, from, sure);
            const own = heard.filter((event) => event.id === id);
            const text = `subscriber ${n}, ${id}: ${own.length} events`;
            assert(own.length >= least, `${text}, and not ${least}`);
            compared += least;
          }
          continue;
        }
        for (const event of events) {
          const { edits, rights } = documents.get(event.id);
          const cause = edits.find((e) => e.name === event.name);
          const secret = rights.some(
            ({ level, from, to }) =>
              level === "none" && from <= cause?.begin && to >= event.time,
          );
          assert(!secret, `an event of ${event.id} after the end of a right`);
        }
      }
    // One edit after the other, in a document that all three can see.
    const [, , shown] = probes;
    const fresh = [];
    const heard = subscribers.map(({ window }) => () => {
      const own = window.events.filter(({ id }) => id === shown.id);
      return own.map(({ name }) => name).filter((name) => fresh.includes(name));
    });
    for (let n = 0; n < 5; n++) {
      const { name, known } = await edit(shown);
      assert.equal(known, "stored");
      fresh.push(name);
      await until("the event of " + name, () =>
        heard.every((names) => names().includes(name)),
      );
    }
    for (const names of heard.slice(0, 2))
      assert.deepEqual(names(), fresh, "each edit once");
    counts["compared events"] = compared;
    counts.connections = subscribers.flatMap(({ windows }) => windows).length;
    return {
      documents: documents.size,
      "lost creations": lostCreations,
      ...counts,
    };
  } catch (error) {
    console.log(`The servers wrote:\n${fleet.server.log().slice(-6000)}`);
    throw error;
  } finally {
    running = false;
    for (const subscriber of subscribers) subscriber.close();
    await fleet.close();
  }
}

const first = Number(values.seed ?? randomInt(2 ** 31));
const work = Number(values.work);
for (let n = 0; n < Number(values.runs); n++) {
  const seed = first + n;
  console.log(`seed ${seed}`);
  const began = performance.now();
  longest = undefined;
  outages = [];
  try {
    const counts = await run(seed, work);
    const seconds = ((performance.now() - began) / 1000).toFixed(1);
    const text = Object.entries(counts).map(([what, n]) => `${n} ${what}`);
    const { what, time } = longest;
    text.push(`at most ${(time / 1000).toFixed(1)} s for "${what}"`);
    console.log(`ok   seed ${seed} in ${seconds} s: ${text.join(", ")}`);
  } catch (error) {
    console.log(
      `FAIL seed ${seed}. Run it again with: node interop/fleet-random.mjs --seed ${seed} --work ${work}`,
    );
    throw error;
  }
}
