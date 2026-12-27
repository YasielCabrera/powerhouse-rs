// Pieces of workflows in the Worker: polls over a sleep and kills, calls with
// an effect outside, and a sign-in with OAuth.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/pieces.mjs [part of the name of a check]
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { gzipSync } from "node:zlib";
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
import { request } from "node:http";
import { gunzipSync } from "node:zlib";
const text = { type: "SHORT_TEXT", displayName: "Text", required: true };
const named = (name, more) => ({ name, displayName: name, description: name, requireAuth: false, ...more });
const get = async (url) => {
  const answer = await fetch(url);
  if (!answer.ok) throw Error("the service said " + answer.status);
  return answer.json();
};
// node-fetch reads an answer like this.
const packed = () => new Promise((resolve, reject) => {
  request("${MAIL}/packed", { headers: { "accept-encoding": "gzip" } }, async (answer) => {
    const parts = await Array.fromAsync(answer);
    const raw = answer.rawHeaders;
    const coding = raw[raw.findIndex((name) => name.toLowerCase() === "content-encoding") + 1];
    resolve({ coding, text: String(gunzipSync(Buffer.concat(parts))) });
  }).on("error", reject).end();
});
const read = async ({ auth }) => {
  console.log("the token is " + auth.access_token);
  const answer = await fetch("${MAIL}/inbox", { headers: { authorization: "Bearer " + auth.access_token } });
  return { status: answer.status, echo: auth.access_token };
};
export const mail = {
  displayName: "Mail",
  logoUrl: "",
  auth: { type: "OAUTH2", displayName: "Account", required: true, authUrl: "${MAIL}/auth", tokenUrl: "${MAIL}/token", scope: ["mail.read"] },
  actions: () => ({
    get: named("get", { props: { url: text }, run: ({ propsValue }) => get(propsValue.url) }),
    packed: named("packed", { props: {}, run: packed }),
    send: named("send", {
      props: { id: text },
      run: async ({ propsValue: { id } }) =>
        (await fetch("${MAIL}/send/" + id, { method: "POST" })).json(),
    }),
    read: named("read", { requireAuth: true, props: {}, run: read }),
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
        const items = (await get("${MAIL}/items")).filter(({ n }) => n > last);
        await store.put("last", Math.max(last, ...items.map(({ n }) => n)));
        return items;
      },
    }),
  }),
};`;
const own = (id, actionName, config, more) => ({
  ...step(id, actionName, config),
  pieceName: PIECE,
  pieceVersion: "1.0.0",
  ...more,
});

/** All names of the internet lead to this service. `on` has its answers. */
async function service(url, on, run) {
  const server = createServer(async (request, answer) => {
    const { host } = request.headers;
    const address = new URL(request.url, `http://${host}`);
    if (host.startsWith("127.0.0.1")) {
      // The service that knows the accounts.
      const found = await fetch(url + address.pathname + address.search);
      return answer.writeHead(found.status).end(await found.text());
    }
    let body = "";
    for await (const part of request) body += part;
    const [, name, ...rest] = address.pathname.split("/");
    const reply = await on[name]?.({ rest, body, request, address });
    if (reply === undefined) answer.writeHead(404);
    if (reply instanceof Buffer)
      return answer.writeHead(200, { "content-encoding": "gzip" }).end(reply);
    answer.end(JSON.stringify(reply ?? null));
  });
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
function signedIn(name, { workflows, on, factor = 1, more, secrets }, run) {
  if (!name.includes(only)) return;
  return renown((url, address, _, { first }) =>
    service(url, on, (port) => {
      const settings = {
        ...OPEN,
        node: { ...OPEN.node, renown: { source: "rest", url } },
        authorization: { policy: "ADMIN_ONLY", admins: [address] },
        workflows,
        ...more,
      };
      const all = {
        PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64),
        ...clock(factor),
        ...secrets,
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
        { triggerName: "received", pieceName: PIECE, pieceVersion: "1.0.0" },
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
        own("send", "send", { id: "{{trigger.payload.id}}" }),
      ),
      flow("read", "manual", {}, own("get", "get", { url: MAIL + "/none" })),
      flow("packed", "manual", {}, own("packed", "packed", {})),
      flow(
        "inside",
        "manual",
        {},
        own("get", "get", { url: "http://10.1.2.3/secret" }),
      ),
    ],
    on: {
      send: async ({ rest: [id] }) => {
        sent.push(id);
        await atSend?.();
        return { id };
      },
      packed: () => gzipSync("small"),
      secret: () => assert.fail("a piece reached a private address"),
    },
  },
  async (host, fire) => {
    const run = await fire("send", { id: "quiet" });
    assert.equal(run.status, "SUCCEEDED", run.error);
    // The piece says what went wrong, and nobody can say more.
    const none = await fire("read");
    assert.match(none.error, /the service said 404/);
    const packed = await fire("packed");
    assert.equal(packed.status, "SUCCEEDED", packed.error);
    assert.deepEqual(packed.steps[0].output, { coding: "gzip", text: "small" });
    const inside = await fire("inside");
    assert.match(inside.error, /denied/);
    assert.equal(inside.steps[0].status, "FAILED");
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

const SECRETS = ["first-access", "second-access", "the-refresh", "of-the-app"];
const asked = [];
const tokens = {
  authorization_code: () => ({
    access_token: SECRETS[0],
    refresh_token: SECRETS[2],
    expires_in: 60,
    token_type: "Bearer",
    scope: "mail.read",
  }),
  refresh_token: () => ({
    access_token: SECRETS[1],
    expires_in: 3600,
    token_type: "Bearer",
  }),
};
const used = [];
const signIn = signedIn(
  "A sign-in with OAuth, and one renewal for two steps",
  {
    workflows: ["one", "two"].map((id) =>
      flow(id, "manual", {}, own("read", "read", {}, { connectionId: "mail" })),
    ),
    more: {
      workflowOauth: {
        apps: [{ id: "provider", clients: { web: "MAIL_CLIENT" } }],
        connections: [
          {
            id: "mail",
            name: "Team inbox",
            appId: "provider",
            connectorId: PIECE,
            workflowId: "one",
            sharedWorkflowIds: ["two"],
            authUrl: "https://mail.example.com/auth",
            tokenUrl: "https://mail.example.com/token",
            scopes: ["mail.read"],
          },
        ],
      },
    },
    secrets: {
      MAIL_CLIENT: JSON.stringify({
        web: { client_id: "team", client_secret: SECRETS[3] },
      }),
    },
    on: {
      token: async ({ body }) => {
        const form = Object.fromEntries(new URLSearchParams(body));
        asked.push(form);
        // Long enough for the second step to ask as well.
        await delay(300);
        return tokens[form.grant_type]();
      },
      inbox: ({ request }) => {
        used.push(request.headers.authorization);
        return [];
      },
    },
  },
  async (host, fire) => {
    const { workflowRuntime } = await host.query(`mutation { workflowRuntime {
      startOAuth(connectionId: "mail") { authorizationUrl redirectUri state }
    } }`);
    const { authorizationUrl, redirectUri, state } = workflowRuntime.startOAuth;
    const { origin, pathname } = new URL(redirectUri);
    assert.equal(origin, "https://switchboard.test");
    const shown = new URL(authorizationUrl).searchParams;
    assert.equal(shown.get("client_id"), "team");
    assert.equal(shown.get("redirect_uri"), redirectUri);
    // The person can take longer than the object stays awake.
    await host.restart();
    const back = `${pathname}?state=${state}&code=a-code`;
    const answer = await host.fetch(back, { headers: { authorization: "" } });
    assert.equal(answer.status, 200, await answer.text());
    assert.equal(asked[0].client_secret, SECRETS[3]);
    // The token is over then, and the account of the test is not.
    Object.assign(host.secrets, clock(1, 90_000));
    await host.restart();
    const ends = await Promise.all([fire("one"), fire("two")]);
    for (const { status, error, steps } of ends) {
      assert.equal(status, "SUCCEEDED", error);
      assert.deepEqual(steps[0].output, {
        status: 200,
        echo: "[redacted:secret]",
      });
    }
    assert.deepEqual(
      asked.map((form) => form.grant_type),
      ["authorization_code", "refresh_token"],
    );
    assert.deepEqual(used, Array(2).fill("Bearer " + SECRETS[1]));
    await host.server.stop();
    const disk = host.bytes();
    for (const secret of [...SECRETS, "a-code"]) {
      assert(!disk.includes(secret), `the disk has ${secret}`);
      assert(!host.server.log().includes(secret), `the log has ${secret}`);
    }
  },
);

await Promise.all([poll, effects, signIn]);
finish();
