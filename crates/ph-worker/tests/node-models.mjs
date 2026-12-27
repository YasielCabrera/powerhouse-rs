// Models that need Node, in the companion of a Worker. A small server between
// both counts the messages and plays a container that ends.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/node-models.mjs [--no-build]
// With --measure it only edits a document of 3 MB, and tells what that needs.
import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import WebSocket, { WebSocketServer } from "ws";
import { startCompanion } from "../../../interop/companion.mjs";
import { bundleForNode } from "../../ph-model-js/bundle.mjs";
import { check, finish, Native, OPEN, until } from "./harness.mjs";
import { cargo, files, lock, script } from "./packed.mjs";

// Another choice of crates changes their features, and `verify` would build all
// of them a second time.
if (!process.argv.includes("--no-build"))
  cargo("build", "-p", "ph-switchboard", "-p", "ph-cli", "-p", "ph-extensions");
const exe = process.platform === "win32" ? ".exe" : "";
const PROGRAM = resolve("target/debug/ph-extension-host" + exe);

/** The program behind an address that can be away. */
async function companion(run) {
  let program = await startCompanion(PROGRAM);
  const { address, token } = program;
  const own = { token, connections: 0, tries: 0, messages: [], away: false };
  const open = new Set();
  const server = new WebSocketServer({
    port: 0,
    host: "127.0.0.1",
    perMessageDeflate: false,
    maxPayload: 0,
    verifyClient: (_, answer) => {
      own.tries++;
      answer(!own.away, 503, "the container does not start");
    },
  });
  server.on("connection", (client, { headers }) => {
    own.connections++;
    open.add(client);
    const inner = new WebSocket(`ws://${address}`, client.protocol, {
      headers: { authorization: headers.authorization },
      perMessageDeflate: false,
      maxPayload: 0,
    });
    const opened = once(inner, "open").catch(() => client.terminate());
    inner.on("error", () => {});
    inner.on("close", () => client.terminate());
    inner.on("message", (data, binary) => {
      own.answered = performance.now();
      client.send(data, { binary });
    });
    client.on("close", () => {
      open.delete(client);
      inner.terminate();
    });
    client.on("message", async (data, binary) => {
      if (!binary && data.includes('"steps":[')) {
        own.messages.push(data.length);
        own.asked = performance.now();
        if (own.ends) {
          own.ends = false;
          own.away = true;
          await program.kill();
          return;
        }
      }
      await opened;
      if (inner.readyState === WebSocket.OPEN) inner.send(data, { binary });
    });
  });
  await once(server, "listening");
  own.address = `127.0.0.1:${server.address().port}`;
  own.returns = async () => {
    program = await startCompanion(PROGRAM, { listen: address, token });
    own.away = false;
  };
  own.open = open;
  try {
    await run(own);
  } finally {
    for (const client of open) client.terminate();
    server.close();
    await program.kill();
  }
}

async function forNode(name, source, selected) {
  await bundleForNode(source, join(files, name + ".mjs"));
  return lock("test/" + name, "node", name + ".mjs", selected);
}
const far = await forNode(
  "far",
  "./crates/ph-worker/tests/needs-node.ts",
  "NeedsNode",
);
const WITHOUT = { ...OPEN, node: { ...OPEN.node, examples: false } };
const on = (settings) => ({ ...settings, extensions: { companion: true } });

const create = async (host, type) => {
  const { createEmptyDocument } = await host.query(
    `mutation ($type: String!) { createEmptyDocument(documentType: $type) { id } }`,
    { type },
  );
  return createEmptyDocument.id;
};
const action = (type, input = {}) => ({ type, scope: "global", input });
const text = (text) => action("SET_TEXT", { text });
const ask = (host, id, actions) =>
  host.ask(
    `mutation ($id: String!, $actions: [JSONObject!]!) {
      mutateDocument(documentIdentifier: $id, actions: $actions) { id }
    }`,
    { id, actions },
  );
const send = async (host, id, ...actions) => {
  const { errors } = await ask(host, id, actions);
  assert(!errors, JSON.stringify(errors));
};
const hashes = async (host, id) =>
  (await host.operations(id))
    .filter(({ action }) => action.scope === "global")
    .map(({ index, hash, error, action }) => [index, action.type, hash, error]);
/** An error, a value for a scalar, and one that the scalar refuses. */
const ODD = [
  ["REFUSE"],
  ["SET_CODE", { code: "PH-7" }],
  ["SET_CODE", { code: "7" }],
];
/** The first start does not know the models, and asks for them soon. */
const known = (host) =>
  until("the models", async () => (await host.text("/ready")) === "OK");

if (process.argv.includes("--measure")) {
  await companion((own) =>
    check("400 edits of a state", on(OPEN), async (host) => {
      host.companion = own;
      await host.supply([far]);
      await known(host);
      const notes = [];
      for (const [size, fills] of [
        ["small", 0],
        ["3 MB", 3],
      ]) {
        const id = await create(host, "test/needs-node");
        for (let n = 0; n < fills; n++) await send(host, id, action("FILL"));
        const before = own.messages.length;
        const started = performance.now();
        const edits = Array.from({ length: 400 }, (_, n) => text(`Edit ${n}`));
        await send(host, id, ...edits);
        const time = Math.round(performance.now() - started);
        const other = Math.round(own.answered - own.asked);
        const { memory } = await host.usage();
        const calls = own.messages.length - before;
        assert.equal((await host.read(id)).text, "Edit 399");
        notes.push(
          `${size}: ${calls} calls, ${time} ms, of these ${other} ms in the companion, ${(memory / 1e6).toFixed(1)} MB`,
        );
      }
      return notes.join("; ");
    }),
  );
  finish();
  process.exit();
}

const EDITS = [
  action("RENAME_SPRINT", { name: "Release • 東京" }),
  action("ADD_TASK", { id: "a", title: "One" }),
  action("ADD_TASK", { id: "b", title: "Two 🚀" }),
  action("SET_GOAL", { goal: "Ship" }),
  action("ADD_TASK", { id: "a", title: "Again" }),
  action("SET_GOAL", { goal: "Sail" }),
];
const cases = companion(async (own) => {
  const sprint = await forNode("sprint-node", "./interop/sprint.ts", "Sprint");
  const packages = [
    sprint,
    await forNode(
      "ledger-node",
      "./interop/reference-ledger.ts",
      "ReferenceLedger",
    ),
    await forNode("form-node", "./interop/form.ts", "Form"),
    await forNode(
      "quota-node",
      "./crates/ph-model-js/tests/fixtures/family.ts",
      "family",
    ),
  ];
  const found = {};
  const edit = async (host) => {
    const id = await create(host, "lab/sprint");
    await send(host, id, ...EDITS);
    return hashes(host, id);
  };
  await check("Model cases in Node", on(WITHOUT), async (host) => {
    host.companion = own;
    await host.supply(packages);
    await known(host);
    const suites = ["sprint", "ledger", "defaults", "quota"];
    for (const name of suites) {
      const body = readFileSync(`contracts/models/${name}.json`);
      const answer = await host.fetch("/test/cases", { method: "POST", body });
      const text = await answer.text();
      assert.equal(answer.status, 200, text);
      assert.equal(JSON.parse(text).status, "PASS");
    }
    found.companion = await edit(host);
    assert.match(found.companion[4][3], /DuplicateTask/);
    return suites.join(", ");
  });
  await check("Equal hashes in QuickJS", on(WITHOUT), async (host) => {
    host.companion = own;
    const before = own.tries;
    await host.supply([
      await script("sprint", "./interop/sprint.ts", "Sprint"),
    ]);
    found.quickjs = await edit(host);
    assert.equal(own.tries, before, "QuickJS needs no companion");
  });
  const native = new Native(WITHOUT);
  try {
    const manifest = join(native.disk, "sprint/powerhouse.json");
    const bytes = (text) => Buffer.from(text, "base64");
    mkdirSync(dirname(manifest));
    writeFileSync(manifest, bytes(sprint.manifest));
    for (const [path, text] of Object.entries(sprint.files))
      writeFileSync(join(dirname(manifest), path), bytes(text));
    native.settings.node = { ...WITHOUT.node, packages: [manifest] };
    await native.start();
    found.native = await edit(native);
  } finally {
    await native.close();
  }
  assert.equal(found.companion.length, EDITS.length);
  assert.deepEqual(found.companion, found.native);
  assert.deepEqual(found.quickjs, found.native);
  console.log("ok   Equal hashes in the companion and on a native server");
});

const jobs = companion((own) =>
  check("A job, and a container that ends in it", on(OPEN), async (host) => {
    host.companion = own;
    await host.supply([far]);
    await known(host);
    const id = await create(host, "test/needs-node");
    const twin = await create(host, "test/needs-node");
    const sprint = await host.create();
    const many = (name) =>
      Array.from({ length: 400 }, (_, n) =>
        n % 50 ? text(`${name} ${n}`) : action(...ODD[(n / 50) % 3]),
      );
    let before = own.messages.length;
    await send(host, twin, ...many("Edit"));
    const calls = own.messages.length - before;
    assert(calls <= 5, `${calls} messages for 400 actions`);
    assert.equal((await host.read(twin)).text, "Edit 399");

    // A start and a read of a known document need no process.
    await until("the end of the connection", () => own.open.size === 0);
    const { tries } = own;
    await host.restart();
    assert.equal(await host.text("/ready"), "OK");
    assert.equal((await host.read(twin)).text, "Edit 399");
    assert.equal(own.tries, tries, "something woke the companion");

    // The container ends when the work arrives, and does not start again.
    own.ends = true;
    const edits = ask(host, id, many("Edit")).catch(() => {});
    await until("the end of the container", () => own.away);
    for (let n = 0; n < 20; n++) await host.edit(sprint, `Beside ${n}`);
    const unread = await ask(host, sprint, [action("SET_GOAL", { goal: "x" })]);
    assert(!unread.errors, JSON.stringify(unread.errors));
    assert(own.away);
    assert.equal((await host.read(sprint)).name, "Beside 19");
    assert.equal((await host.read(id)).text, "");
    // The job is on the disk, so the end of the object changes nothing.
    await host.restart();
    assert.equal(await host.text("/ready"), "OK");
    await edits;
    await until("a try", () => own.tries > tries + 2);
    await own.returns();
    await until(
      "the job",
      async () => (await host.read(id)).text === "Edit 399",
    );
    assert.deepEqual(await hashes(host, id), await hashes(host, twin));
    return `${calls} message for 400 actions, ${own.tries} connections`;
  }),
);

/** The server checks a value with the scalar of the model, and nobody waits in a
 * queue for that. */
const requests = companion((own) =>
  check("A request that needs the model", on(OPEN), async (host) => {
    host.companion = own;
    await host.supply([far]);
    await known(host);
    await until("the end of the connection", () => own.open.size === 0);
    const create = (code) =>
      host.ask(
        `mutation ($code: TicketCode!) { NeedsNode {
          createDocument(name: "A", initialState: { global: { text: "", items: [], code: $code } }) {
            state { global { code } }
          }
        } }`,
        { code },
      );
    own.away = true;
    const { errors } = await create("PH-1");
    assert.equal(errors?.[0].extensions.code, "SERVER_BUSY");
    assert.match(errors[0].message, /Try it again later/);
    await host.create();
    own.away = false;
    await until("the companion", async () => {
      const { data } = await create("PH-1");
      return data?.NeedsNode?.createDocument.state.global.code === "PH-1";
    });
    const wrong = await create("1");
    assert.notEqual(wrong.errors?.[0].extensions?.code, "SERVER_BUSY");
    assert(wrong.errors);
  }),
);

const refused = check("Without the setting", OPEN, async (host) => {
  await host.supply([far]);
  const ready = await host.text("/ready");
  assert.match(ready, /the package test\/far is set aside/);
  assert(host.count(/need Node.*extensions\.companion.*QuickJS/));
  host.settings.extensions = { companion: true };
  await host.restart();
  assert.match(
    await host.text("/ready"),
    /the deployment has no binding COMPANION/,
  );
  await host.create();
});

await Promise.all([cases, jobs, requests, refused]);
finish();
