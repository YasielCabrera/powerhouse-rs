// Sign in a workflow connection with a real provider, wait until its token has
// ended, and let the server refresh it. You approve the sign-in in a browser.
// Register http://127.0.0.1:8765/api/@powerhousedao/switchboard/oauth/callback
// as the redirect address of the client.
import assert from "node:assert/strict";
import { once } from "node:events";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { access, graphql, hide, live, say } from "./live.mjs";

const env = access({
  needs: [
    "PH_LIVE_OAUTH_AUTH_URL",
    "PH_LIVE_OAUTH_TOKEN_URL",
    "PH_LIVE_OAUTH_CLIENT_ID",
    "PH_LIVE_OAUTH_CLIENT_SECRET",
    "PH_LIVE_OAUTH_SCOPES",
  ],
  optional: ["PH_LIVE_OAUTH_PORT"],
  secret: ["PH_LIVE_OAUTH_CLIENT_SECRET"],
});
const port = Number(env.PH_LIVE_OAUTH_PORT ?? 8765);

// The server asks for its tokens through this process, so that the check sees
// when a token ends and when the provider gives out the next one.
let ends;
let refreshed = false;
const relay = createServer(async (req, res) => {
  try {
    const parts = [];
    for await (const part of req) parts.push(part);
    const body = Buffer.concat(parts);
    const headers = Object.fromEntries(
      ["content-type", "authorization", "accept"]
        .filter((name) => req.headers[name])
        .map((name) => [name, req.headers[name]]),
    );
    const address = env.PH_LIVE_OAUTH_TOKEN_URL;
    const answer = await fetch(address, { method: "POST", headers, body });
    const text = await answer.text();
    if (answer.ok) {
      const token = JSON.parse(text);
      hide(token.access_token);
      hide(token.refresh_token);
      const kind = new URLSearchParams(body.toString()).get("grant_type");
      if (kind === "refresh_token" && Date.now() >= ends) refreshed = true;
      ends = Date.now() + token.expires_in * 1000;
    }
    const type = answer.headers.get("content-type") ?? "application/json";
    res.writeHead(answer.status, { "content-type": type }).end(text);
  } catch (error) {
    say(`The provider gave no token: ${error}`);
    res.writeHead(502).end();
  }
});

await live("OAuth provider", async (context) => {
  const { folder, administrator, start, step, undo } = context;
  const { address, token } = await administrator();
  relay.listen(0, "127.0.0.1");
  await once(relay, "listening");
  undo("the relay", () => relay.close());
  const client = join(folder, "client.json");
  writeFileSync(
    client,
    JSON.stringify({
      installed: {
        client_id: env.PH_LIVE_OAUTH_CLIENT_ID,
        client_secret: env.PH_LIVE_OAUTH_CLIENT_SECRET,
      },
    }),
    { mode: 0o600 },
  );
  const piece = "@powerhousedao/piece-core";
  const { url, log } = await start({
    node: { dataDir: "server" },
    server: { port },
    authorization: { policy: "ADMIN_ONLY", admins: [address] },
    workflows: [
      {
        id: "check",
        definition: {
          trigger: {
            id: "start",
            triggerName: "manual",
            pieceName: piece,
            pieceVersion: "1",
            connectionId: "account",
          },
          steps: [],
          edges: [],
        },
      },
    ],
    workflowOauth: {
      apps: [{ id: "provider", clients: { desktop: client } }],
      connections: [
        {
          id: "account",
          name: "Account",
          appId: "provider",
          connectorId: piece,
          workflowId: "check",
          authUrl: env.PH_LIVE_OAUTH_AUTH_URL,
          tokenUrl: `http://127.0.0.1:${relay.address().port}/token`,
          scopes: env.PH_LIVE_OAUTH_SCOPES.split(/\s+/),
        },
      ],
    },
  });
  const run = async (query, variables) => {
    const data = await graphql(url + "/graphql", query, variables, token);
    return data.workflowRuntime;
  };
  const works = async () => {
    const query =
      'mutation{workflowRuntime{checkConnection(connectionId:"account"){ok detail}}}';
    const { checkConnection } = await run(query);
    assert(checkConnection.ok, checkConnection.detail ?? log());
  };
  let signedIn = false;
  await step("A person signs in", async () => {
    const { startOAuth } = await run(
      'mutation($to:String!){workflowRuntime{startOAuth(connectionId:"account",redirectUri:$to){authorizationUrl state}}}',
      { to: `${url}/api/@powerhousedao/switchboard/oauth/callback` },
    );
    say(
      `Open this address, approve, and press the button on the page after it:\n\n  ${startOAuth.authorizationUrl}\n`,
    );
    for (let wait = 0; wait < 300; wait++) {
      const { oauthAttempt } = await run(
        "query($state:String!){workflowRuntime{oauthAttempt(state:$state){status error}}}",
        { state: startOAuth.state },
      );
      if (oauthAttempt.status === "OK") return void (signedIn = true);
      assert.equal(oauthAttempt.status, "PENDING", oauthAttempt.error);
      await delay(1000);
    }
    throw Error("Nobody approved the sign-in within 5 minutes");
  });
  if (!signedIn) return;
  await step("The connection has a token", works);
  await step("The server refreshes the token after its end", async () => {
    assert(ends, "The tokens of this provider do not end");
    const wait = Math.max(0, ends - Date.now()) + 2000;
    say(
      `Waiting ${Math.ceil(wait / 1000)} seconds, until the token has ended.`,
    );
    await delay(wait);
    await works();
    assert(refreshed, "The server did not ask for a new token");
  });
  say("Remove the access of this client in your account at the provider.");
});
