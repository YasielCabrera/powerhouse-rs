// A drive moves between two objects that are one server, while clients write
// and one of the objects ends.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/moves.mjs [--large]
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { Sprint } from "../../../interop/sprint.ts";
import { startConnect } from "../../../interop/server.ts";
import { check, EDIT, finish, rename, renown, until } from "./harness.mjs";

const TWO = { PH_SWITCHBOARD_OBJECTS: "2" };
/** The objects by their names, for the requests that look inside. */
const OBJECTS = ["switchboard", "switchboard-2"];
const at = (drive) => ({ headers: { "drive-id": drive } });
const code = ({ errors }) => errors?.[0].extensions?.code;
/** With this, it measures how long a drive with many documents waits. */
const large = process.argv.includes("--large");
const CLIENTS = large ? 4 : 2;
const DOCUMENTS = large ? 500 : 60;

const state = async (host, driveId) =>
  (
    await host.query(
      `query ($driveId: String!) { driveMove(driveId: $driveId) {
        object toObject state documents copied error } }`,
      { driveId },
    )
  ).driveMove;
const order = (host, driveId, toObject) =>
  host.query(
    `mutation ($driveId: String!, $toObject: Int!) {
      moveDrive(driveId: $driveId, toObject: $toObject) { state } }`,
    { driveId, toObject },
  );

/** A client that writes one document after the other. It sends a write again
 * that the server refused, and never one that can have worked. */
class Client {
  accepted = [];
  /** The object ended during these. */
  open = [];
  refused = 0;
  /** The longest time from one accepted write to the next one. */
  longest = 0;
  constructor(host, name, documents, init) {
    Object.assign(this, { host, name, documents, init });
  }
  async run(signal) {
    let last = performance.now();
    for (let n = 0; !signal.aborted; n++) {
      const write = [
        this.documents[n % this.documents.length],
        `${this.name} ${n}`,
      ];
      const [id, name] = write;
      const actions = rename(name);
      for (;;) {
        // An object that ends can cut the connection.
        const answer = await this.host
          .ask(EDIT, { id, actions }, this.init)
          .catch(() => ({ status: 503 }));
        if (answer.status === 200 && !answer.errors) {
          this.accepted.push(write);
          this.longest = Math.max(this.longest, performance.now() - last);
          last = performance.now();
          break;
        }
        assert.equal(answer.status, 503, JSON.stringify(answer));
        if (code(answer) !== "DRIVE_MOVING") {
          this.open.push(write);
          await delay(50);
          break;
        }
        this.refused++;
        await delay(20);
      }
    }
  }
}

async function moves(host) {
  const drive = await host.drive();
  const documents = [];
  while (documents.length < DOCUMENTS)
    documents.push(
      ...(await Promise.all(
        Array.from({ length: 10 }, () => host.create({ parent: drive })),
      )),
    );
  // One finds the object by the header, and the other one has no idea.
  const clients = Array.from(
    { length: CLIENTS },
    (_, n) =>
      new Client(
        host,
        `client ${n}`,
        documents.filter((_, d) => d % CLIENTS === n),
        n % 2 ? {} : at(drive),
      ),
  );
  const stop = new AbortController();
  let failure;
  const running = Promise.all(clients.map((c) => c.run(stop.signal)));
  running.catch((error) => (failure = error));

  const before = (await state(host, drive)).object;
  const seen = [];
  // There and back. The old object ends in the first move, and the new one in
  // the second.
  for (const [round, to] of [3 - before, before].entries()) {
    await order(host, drive, to);
    const ends = OBJECTS[round ? to - 1 : 2 - to];
    let ended = large;
    await until("the drive does not arrive", async () => {
      const now = await state(host, drive).catch(() => undefined);
      if (!now) return false;
      if (seen.at(-1) !== now.state) seen.push(now.state);
      assert.notEqual(now.state, "FAILED", now.error);
      if (!ended && now.state !== "PREPARING") {
        ended = true;
        await host.fetch("/test/panic", { object: ends });
      }
      return now.state === "RESTS" && now.object === to;
    });
    assert(ended, `the move was too fast: ${seen}`);
    // All clients go on in the new place.
    const counts = clients.map(({ accepted }) => accepted.length);
    await until("a client does not write", () => {
      if (failure) throw failure;
      return clients.every(({ accepted }, n) => accepted.length > counts[n]);
    });
    // Only the new one answers, and the old one says so.
    const old = { ...at(drive), path: `/objects/${3 - to}/graphql` };
    const answer = await host.ask("{ __typename }", {}, old);
    assert.equal(answer.status, 421);
    assert.equal((await host.json(`/d/${drive}`)).id, drive);
  }
  stop.abort();
  await running;

  const written = new Map(documents.map((id) => [id, []]));
  await Promise.all(
    documents.map(async (id) => written.set(id, await host.names(id))),
  );
  const times = ([id, name]) =>
    written.get(id).filter((other) => other === name).length;
  const all = clients.flatMap(({ accepted }) => accepted);
  const bad = all.filter((write) => times(write) !== 1);
  assert.deepEqual(bad, [], "accepted writes that are not there once");
  const open = clients.flatMap((client) => client.open);
  assert(open.every((write) => times(write) <= 1));

  // Timers of an object that ended count forever, so this needs a new process.
  await host.restart();
  await order(host, drive, 3 - before);
  await arrival(host, drive, 3 - before);
  await until("the objects do not come to rest", async () => {
    for (const object of OBJECTS) {
      const { timers, alarm } = await host.usage(object);
      if (timers || (alarm && alarm < Date.now() + 60_000)) return false;
    }
    return true;
  });
  // The old object keeps nothing of the move.
  await host.stop();
  for (const name of ["runtime.leaving", "runtime.arriving"])
    assert.deepEqual(host.rows(name), []);
  const refused = clients.reduce((sum, client) => sum + client.refused, 0);
  const longest = Math.max(...clients.map((client) => client.longest));
  return `${all.length} accepted writes, ${open.length} without an answer, ${refused} repeated, ${Math.round(longest)} ms without a write, ${seen.join(" ")}`;
}

/** Waits for the end of the move to this object. */
const arrival = (host, drive, to) =>
  until("the drive does not arrive", async () => {
    const now = await state(host, drive);
    assert.notEqual(now.state, "FAILED", now.error);
    return now.state === "RESTS" && now.object === to;
  });

/** A peer in TypeScript edits a drive on its way, and somebody on the server. */
async function follows(host) {
  const drive = await host.drive();
  const id = await host.create({ parent: drive });
  // The peer has no account.
  for (const document of [drive, id])
    await host.query(
      `mutation ($id: String!) {
        setDocumentProtection(documentIdOrSlug: $id, protected: false) { protected } }`,
      { id: document },
    );
  const link = await host.json(`/d/${drive}`);
  const { pathname, search } = new URL(link.graphqlEndpoint);
  const peer = await startConnect(host.url + pathname + search, drive, [
    reactorDriveDocumentModelModule,
  ]);
  try {
    const known = async () => {
      const all = await peer.operations(id).catch(() => []);
      const own = all.filter(({ action }) => action.scope === "global");
      own.sort((a, b) => a.index - b.index || a.skip - b.skip);
      const names = [];
      // An operation with a skip replaces those before it.
      for (let at = own.length - 1, next = Infinity; at >= 0; at--) {
        const { index, skip, action } = own[at];
        if (index >= next) continue;
        names.unshift(action.input.name);
        next = index - skip;
      }
      return names;
    };
    await until(
      "the peer has no document",
      async () => (await peer.operations(id).catch(() => [])).length > 0,
    );
    const sent = [];
    const both = async (name) => {
      await peer.write.execute(id, "main", [
        Sprint.actions.renameSprint({ name: `Peer ${name}` }),
      ]);
      await until("the drive takes no write", async () => {
        const actions = rename(`Server ${name}`);
        const answer = await host.ask(EDIT, { id, actions });
        if (answer.status === 200)
          assert(!answer.errors, JSON.stringify(answer));
        return answer.status === 200;
      });
      sent.push(`Peer ${name}`, `Server ${name}`);
    };
    const before = (await state(host, drive)).object;
    for (const to of [3 - before, before]) {
      await both(`before ${to}`);
      await order(host, drive, to);
      const arrived = arrival(host, drive, to);
      for (let n = 0; n < 5; n++) await both(`${n} on the way to ${to}`);
      await arrived;
      await both(`in ${to}`);
    }
    const complete = (names) =>
      sent.every((name) => names.filter((n) => n === name).length === 1);
    await until("the server has not all edits", async () =>
      complete((await host.names(id)).filter(Boolean)),
    );
    await until("the peer has not all edits", async () => {
      const [here, there] = [await known(), await host.names(id)];
      return complete(here) && here.at(-1) === there.at(-1);
    });
    return `${sent.length} edits`;
  } finally {
    await peer.close();
  }
}

await renown(async (url, address, authorization) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
  };
  for (const [name, run] of [
    ["A drive moves while clients write, and an object ends", moves],
    ["A TypeScript peer follows a drive that moves", follows],
  ])
    await check(
      name,
      settings,
      (host) => {
        host.headers = { authorization };
        return run(host);
      },
      TWO,
    );
});
finish();
