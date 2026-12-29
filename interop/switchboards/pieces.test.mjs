// Workflow pieces and their connections. A server on this computer plays the
// service of the piece.
import assert from "node:assert/strict";
import { once } from "node:events";
import {
  globSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { gzipSync } from "node:zlib";
import { archive } from "../archive.mjs";
import { PUBLIC } from "../target.mjs";
import { flow, step } from "../workflows.mjs";

const PIECE = "@team/piece-mail";
/** A piece as Activepieces publishes it, with the address of its service. */
const source = (mail) => `
import { request } from "node:http";
import { gunzipSync } from "node:zlib";
const text = { type: "SHORT_TEXT", displayName: "Text", required: true };
const named = (name, more) => ({ name, displayName: name, description: name, requireAuth: false, props: {}, ...more });
const get = async ({ propsValue: { url } }) => {
  const answer = await fetch(url);
  if (!answer.ok) throw Error("the service said " + answer.status);
  return answer.json();
};
// node-fetch reads an answer like this.
const packed = () => new Promise((resolve, reject) => {
  request("${mail}/packed", { headers: { "accept-encoding": "gzip" } }, async (answer) => {
    const parts = await Array.fromAsync(answer);
    const raw = answer.rawHeaders;
    const coding = raw[raw.findIndex((name) => name.toLowerCase() === "content-encoding") + 1];
    resolve({ coding, text: String(gunzipSync(Buffer.concat(parts))) });
  }).on("error", reject).end();
});
const read = async ({ auth }) => {
  console.log("the token is " + auth.access_token);
  const answer = await fetch("${mail}/inbox", { headers: { authorization: "Bearer " + auth.access_token } });
  return { status: answer.status, echo: auth.access_token };
};
export const mail = {
  displayName: "Mail",
  logoUrl: "",
  auth: { type: "OAUTH2", displayName: "Account", required: true, authUrl: "${mail}/auth", tokenUrl: "${mail}/token", scope: ["mail.read"] },
  actions: () => ({
    get: named("get", { props: { url: text }, run: get }),
    packed: named("packed", { run: packed }),
    read: named("read", { requireAuth: true, run: read }),
  }),
  triggers: () => ({}),
};`;
const own = (id, actionName, config, more) => ({
  ...step(id, actionName, config),
  pieceName: PIECE,
  pieceVersion: "1.0.0",
  ...more,
});

/** A server with the piece, and the service with these answers. */
async function withPiece({ kind, start }, { settings, secrets, on }, run) {
  let port;
  const service = createServer(
    { keepAliveTimeout: 0 },
    async (request, answer) => {
      const { host } = request.headers;
      const { pathname, search } = new URL(request.url, "http://x");
      if (host.startsWith("127.0.0.1") && !host.endsWith(`:${port}`)) {
        // In a Worker this is all of the network, and so also the service that
        // knows the accounts.
        const found = await fetch(`http://${host}${pathname}${search}`);
        return answer.writeHead(found.status).end(await found.text());
      }
      let body = "";
      for await (const part of request) body += part;
      const reply = await on[pathname.slice(1)]?.({ body, request });
      if (reply === undefined) answer.writeHead(404);
      if (reply instanceof Buffer)
        return answer.writeHead(200, { "content-encoding": "gzip" }).end(reply);
      answer.end(JSON.stringify(reply ?? null));
    },
  );
  service.listen(0, "127.0.0.1");
  await once(service, "listening");
  port = service.address().port;
  // A Worker reaches no private address, and a native server only this one.
  const mail = (scheme) =>
    kind === "worker"
      ? `${scheme}://mail.example.com`
      : `http://127.0.0.1:${port}`;
  const piece = {
    ...{ kind: "piece", path: "code.mjs", export: "mail" },
    options: { name: PIECE, version: "1.0.0" },
  };
  const contents = { "code.mjs": source(mail("http")) };
  try {
    const server = await start(settings(mail), {
      secrets: { PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64), ...secrets },
      packages: [archive("@team/mail", contents, { extensions: [piece] })],
      internet: port,
    });
    const fire = async (id) => {
      const query = `mutation ($id: String!) { workflowRuntime {
        fire(workflowId: $id) { status error steps { status error output } }
      } }`;
      return (await server.query(query, { id })).workflowRuntime.fire;
    };
    await run(server, fire);
  } finally {
    service.closeAllConnections();
    service.close();
  }
}

const TOKENS = ["first-access", "second-access", "the-refresh"];
const CLIENT_SECRET = "of-the-app";

export const tests = [
  [
    "The answers and the errors of an action",
    { own: true, internet: true },
    (context) => {
      const flows = (mail) => [
        ["get", { url: `${mail("http")}/item` }],
        ["none", { url: `${mail("http")}/none` }, "get"],
        ["inside", { url: "http://10.1.2.3/item" }, "get"],
        ["packed", {}],
      ];
      const on = {
        item: ({ request }) => {
          assert(!request.headers.host.startsWith("10."), "a private address");
          return { id: 1 };
        },
        packed: () => gzipSync("small"),
      };
      const settings = (mail) => ({
        node: {},
        workflows: flows(mail).map(([id, config, action = id]) =>
          flow(id, "manual", {}, own("step", action, config)),
        ),
      });
      return withPiece(context, { settings, on }, async (_, fire) => {
        const [get, none, inside, packed] = await Promise.all(
          ["get", "none", "inside", "packed"].map(fire),
        );
        assert.equal(get.status, "SUCCEEDED", get.error);
        assert.deepEqual(get.steps[0].output, { id: 1 });
        assert.match(none.error, /the service said 404/);
        assert.match(inside.error, /denied/);
        assert.equal(inside.steps[0].status, "FAILED");
        assert.equal(packed.status, "SUCCEEDED", packed.error);
        const expected = { coding: "gzip", text: "small" };
        assert.deepEqual(packed.steps[0].output, expected);
      });
    },
  ],
  [
    "A sign-in with OAuth, and one renewal for two steps",
    { own: true, internet: true },
    async (context) => {
      const client = JSON.stringify({
        web: { client_id: "team", client_secret: CLIENT_SECRET },
      });
      const folder = mkdtempSync(join(tmpdir(), "ph-client-"));
      const file = join(folder, "client.json");
      writeFileSync(file, client);
      const worker = context.kind === "worker";
      const settings = (mail) => ({
        node: {},
        workflows: ["one", "two"].map((id) =>
          flow(
            id,
            "manual",
            {},
            own("read", "read", {}, { connectionId: "mail" }),
          ),
        ),
        workflowOauth: {
          // A Worker has no files, so there it is the name of a secret.
          apps: [
            { id: "provider", clients: { web: worker ? "MAIL_CLIENT" : file } },
          ],
          connections: [
            {
              id: "mail",
              name: "Team inbox",
              appId: "provider",
              connectorId: PIECE,
              workflowId: "one",
              sharedWorkflowIds: ["two"],
              authUrl: `${mail("https")}/auth`,
              tokenUrl: `${mail("https")}/token`,
              scopes: ["mail.read"],
            },
          ],
        },
      });
      const [asked, used] = [[], []];
      const tokens = {
        authorization_code: {
          access_token: TOKENS[0],
          refresh_token: TOKENS[2],
          expires_in: 1,
          token_type: "Bearer",
          scope: "mail.read",
        },
        refresh_token: {
          access_token: TOKENS[1],
          expires_in: 3600,
          token_type: "Bearer",
        },
      };
      const on = {
        token: async ({ body }) => {
          const form = Object.fromEntries(new URLSearchParams(body));
          asked.push(form);
          // Long enough for the second step to ask as well.
          await delay(300);
          return tokens[form.grant_type];
        },
        inbox: ({ request }) => {
          used.push(request.headers.authorization);
          return [];
        },
      };
      const secrets = worker ? { MAIL_CLIENT: client } : {};
      const run = async (server, fire) => {
        const { workflowRuntime } = await server.query(`mutation {
          workflowRuntime { startOAuth(connectionId: "mail") {
            authorizationUrl redirectUri state } } }`);
        const { authorizationUrl, redirectUri, state } =
          workflowRuntime.startOAuth;
        const { origin, pathname } = new URL(redirectUri);
        assert.equal(origin, PUBLIC);
        const shown = new URL(authorizationUrl).searchParams;
        assert.equal(shown.get("client_id"), "team");
        assert.equal(shown.get("redirect_uri"), redirectUri);
        // The server can end before the person has agreed.
        await server.restart();
        const back = `${pathname}?state=${state}&code=a-code`;
        const headers = { authorization: undefined };
        const page = await server.fetch(back, { headers });
        assert.match(await page.text(), /Finish the sign-in/);
        assert.equal(asked.length, 0);
        const body = new URLSearchParams({ confirm: "yes" });
        const press = { method: "POST", headers, body };
        const answer = await server.fetch(back, press);
        assert.equal(answer.status, 200, await answer.text());
        assert.equal(asked[0].client_secret, CLIENT_SECRET);
        // Until the end of the token, one step may still use it while the
        // other one renews it.
        await delay(1_100);
        const ends = await Promise.all(["one", "two"].map(fire));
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
        assert.deepEqual(used, Array(2).fill(`Bearer ${TOKENS[1]}`));
        await server.stop();
        const files = globSync("**/*", {
          cwd: server.disk,
          withFileTypes: true,
        });
        const disk = Buffer.concat(
          files
            .filter((entry) => entry.isFile())
            .map((entry) => readFileSync(join(entry.parentPath, entry.name))),
        );
        for (const secret of [...TOKENS, CLIENT_SECRET, "a-code"]) {
          assert(!disk.includes(secret), `the disk has ${secret}`);
          assert(!server.server.log().includes(secret), `the log: ${secret}`);
        }
      };
      try {
        await withPiece(context, { settings, secrets, on }, run);
      } finally {
        rmSync(folder, { recursive: true, force: true });
      }
    },
  ],
];
