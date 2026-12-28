// Pieces of workflows over the sleeps and kills of an object. What is the same
// on each host is in interop/switchboards/pieces.test.mjs.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/pieces.mjs [part of the name of a check]
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import {
  check,
  clock,
  finish,
  flow,
  OPEN,
  pack,
  renown,
  runs,
  step,
  until,
} from "./harness.mjs";

const only = process.argv[2] ?? "";
const PIECE = "@team/piece-mail";
const MAIL = "http://mail.example.com";
/** A piece as Activepieces publishes it. */
const SOURCE = `
const text = { type: "SHORT_TEXT", displayName: "Text", required: true };
const named = (name, more) => ({ name, displayName: name, description: name, requireAuth: false, ...more });
export const mail = {
  displayName: "Mail",
  logoUrl: "",
  actions: () => ({
    send: named("send", {
      props: { id: text },
      run: async ({ propsValue: { id } }) =>
        (await fetch("${MAIL}/send/" + id, { method: "POST" })).json(),
    }),
  }),
  triggers: () => ({
    received: named("received", {
      type: "POLLING",
      props: {},
      sampleData: {},
      handshakeConfiguration: { strategy: "NONE" },
      onEnable: ({ store }) => store.put("last", 0),
      onDisable: async () => {},
      test: async () => [],
      run: async ({ store }) => {
        const last = await store.get("last");
        const items = (await (await fetch("${MAIL}/items")).json()).filter(({ n }) => n > last);
        await store.put("last", Math.max(last, ...items.map(({ n }) => n)));
        return items;
      },
    }),
  }),
};`;
const PINNED = { pieceName: PIECE, pieceVersion: "1.0.0" };

/** All names of the internet lead to this service. `on` has its answers. */
async function service(url, on, run) {
  const server = createServer(
    { keepAliveTimeout: 0 },
    async (request, answer) => {
      const { host } = request.headers;
      const address = new URL(request.url, `http://${host}`);
      if (host.startsWith("127.0.0.1")) {
        // The service that knows the accounts.
        const found = await fetch(url + address.pathname + address.search);
        return answer.writeHead(found.status).end(await found.text());
      }
      const [, name, ...rest] = address.pathname.split("/");
      const reply = await on[name]?.(...rest);
      if (reply === undefined) answer.writeHead(404);
      answer.end(JSON.stringify(reply ?? null));
    },
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    return await run(server.address().port);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}

/** A server with the piece, these workflows and the service. */
function signedIn(name, { workflows, on, factor = 1 }, run) {
  if (!name.includes(only)) return;
  return renown((url, address, _, { first }) =>
    service(url, on, (port) => {
      const settings = {
        ...OPEN,
        node: { ...OPEN.node, renown: { source: "rest", url } },
        authorization: { policy: "ADMIN_ONLY", admins: [address] },
        workflows,
      };
      const all = {
        PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64),
        ...clock(factor),
      };
      const body = async (host) => {
        // The clock of some checks jumps by hours.
        host.headers = { authorization: await first.token(100_000) };
        host.internet = `external = (address = "127.0.0.1:${port}", http = ())`;
        await host.supply([
          pack("@team/mail", SOURCE, [
            "piece",
            "mail",
            { name: PIECE, version: "1.0.0" },
          ]),
        ]);
        const fire = async (id, payload = {}) => {
          const query = `mutation ($id: String!, $payload: JSONObject) {
            workflowRuntime { fire(workflowId: $id, payload: $payload) {
              status error steps { status error output } } }
          }`;
          const answer = await host.query(query, { id, payload });
          return answer.workflowRuntime.fire;
        };
        return run(host, fire);
      };
      return check(name, settings, body, all);
    }),
  );
}

const items = [];
let polls = 0;
const waiting = [];
const poll = signedIn(
  "A trigger that polls gives each item once over a sleep and kills",
  {
    workflows: [
      flow(
        "inbox",
        { triggerName: "received", ...PINNED },
        { pollEverySeconds: 300 },
        step("check", "assert", { value: "{{trigger.payload.n}}" }),
      ),
    ],
    on: {
      items: async () => {
        polls++;
        await waiting.pop()?.();
        return items;
      },
    },
    // Five minutes are 15 seconds. The platform ends an idle object after ten.
    factor: 20,
  },
  async (host) => {
    const ended = (count) =>
      until(`run ${count}`, () => host.count("run ended") >= count);
    const { number } = await host.usage();
    items.push({ n: 1 });
    await ended(1);
    assert((await host.usage()).number > number, "the object did not sleep");
    // The next poll is due as soon as the server starts again. The first end
    // comes while the piece waits for the service.
    let ahead = 0;
    const later = async () => {
      Object.assign(host.secrets, clock(20, (ahead += 3_600_000)));
      await host.start();
      await host.fetch("/ready").catch(() => {});
    };
    items.push({ n: 2 });
    const asked = polls;
    waiting.push(() => host.server.stop());
    await host.server.stop();
    await later();
    await until("the poll", () => polls > asked);
    await until("the end", () => !waiting.length);
    await host.server.stop();
    await later();
    await ended(1);
    items.push({ n: 3 });
    await host.server.stop();
    await later();
    await ended(1);
    await host.server.stop();
    const all = runs(host);
    assert.deepEqual(
      all.map(({ status, trigger }) => [status, trigger.n]),
      [1, 2, 3].map((n) => ["SUCCEEDED", n]),
    );
    return `${polls} polls`;
  },
);

const sent = [];
let atSend;
const effects = signedIn(
  "A call with an effect outside is never made twice",
  {
    workflows: [
      flow(
        "send",
        "manual",
        {},
        {
          ...step("send", "send", { id: "{{trigger.payload.id}}" }),
          ...PINNED,
        },
      ),
    ],
    on: {
      send: async (id) => {
        sent.push(id);
        await atSend?.();
        return { id };
      },
    },
  },
  async (host, fire) => {
    const run = await fire("send", { id: "quiet" });
    assert.equal(run.status, "SUCCEEDED", run.error);
    // The end comes when the service has the request, and the server has no
    // answer yet.
    for (const id of ["one", "two", "three"]) {
      let arrived = false;
      atSend = async () => {
        arrived = true;
        await host.server.stop();
      };
      const asked = fire("send", { id }).catch(() => {});
      await until("the call", () => arrived);
      await asked;
      await host.server.stop();
      atSend = undefined;
      Object.assign(host.secrets, clock(1, 3_600_000 * sent.length));
      await host.start();
      await host.fetch("/ready");
      await until("the end of the run", async () => {
        const { workflowRuntime } = await host.query(
          `{ workflowRuntime { runs(workflowId: "send") { status } } }`,
        );
        return workflowRuntime.runs.every(({ status }) =>
          ["SUCCEEDED", "FAILED"].includes(status),
        );
      });
    }
    await host.server.stop();
    assert.deepEqual(sent, ["quiet", "one", "two", "three"]);
    const steps = host
      .rows("workflow.steps")
      .map(({ payload }) => JSON.parse(payload))
      .filter(({ key }) => key === "send");
    assert.deepEqual(steps.map(({ status }) => status).sort(), [
      ...Array(3).fill("INDETERMINATE"),
      "SUCCEEDED",
    ]);
  },
);

await Promise.all([poll, effects]);
finish();
