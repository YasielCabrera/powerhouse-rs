// Run the checks of this folder against local stand-ins for the services, so
// that they are known to work before somebody runs them with a real account.
// `--s3` adds a MinIO server in a container for the S3 check.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { buildAndSignCredential } from "@renown/sdk/node";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";

const environment = Object.fromEntries(
  Object.entries(process.env).filter(([name]) => !name.startsWith("PH_LIVE_")),
);
// Two checks wait minutes for a person. They have to notice the stand-in soon.
const NOTICED = 15000;
/** Run one check. `person` acts on each address that the check prints, and
 * the check then has to report a step. */
async function run(script, env, passes, person) {
  const child = spawn(process.execPath, [`interop/live/${script}.mjs`], {
    env: { ...environment, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  const seen = new Set();
  const read = (part) => {
    output += part;
    for (const [, page] of output.matchAll(/^ {2}(http:\S+)$/gm)) {
      if (!person || seen.has(page)) continue;
      seen.add(page);
      const act = async () => {
        const reports = () => output.match(/^(PASS|FAIL) /gm)?.length ?? 0;
        const before = reports();
        await person(page);
        for (const end = Date.now() + NOTICED; reports() === before;) {
          if (child.exitCode !== null) return;
          assert(Date.now() < end, "The check did not notice the sign-in");
          await delay(100);
        }
      };
      act().catch((error) => {
        output += `\n${error.stack}`;
        child.kill();
      });
    }
  };
  child.stdout.on("data", read);
  child.stderr.on("data", read);
  const [code] = await once(child, "close");
  assert.equal(code, 0, output);
  assert.equal(output.match(/^PASS /gm)?.length ?? 0, passes, output);
  if (!passes) assert.match(output, /^SKIP /m);
  for (const [name, value] of Object.entries(env))
    if (/SECRET|KEY/.test(name)) assert(!output.includes(value), name);
  console.log(`PASS  ${script}: ${passes ? "with a stand-in" : "no access"}`);
}
const undo = [];
/** A service on this computer. `answer` returns a status and a body. */
async function service(answer) {
  const server = createServer({ keepAliveTimeout: 0 }, async (req, res) => {
    let body = "";
    for await (const part of req) body += part;
    const url = new URL(req.url, "http://service");
    const [status, result] = answer(url, body, req.headers) ?? [404, {}];
    const text = typeof result === "string";
    res.writeHead(status, {
      "content-type": text ? "text/event-stream" : "application/json",
    });
    res.end(text ? result : JSON.stringify(result));
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  undo.push(() => server.close());
  return `http://127.0.0.1:${server.address().port}`;
}

async function ai() {
  const key = `sk-${randomUUID()}`;
  const model = "test/small";
  const url = await service(({ pathname }, body, { authorization }) => {
    if (pathname === "/models") return [200, { data: [{ id: model }] }];
    if (authorization !== `Bearer ${key}`)
      return [401, { error: { message: "wrong key" } }];
    if (pathname === "/key") return [200, { data: {} }];
    if (pathname !== "/chat/completions") return;
    const message = { role: "assistant", content: "ready" };
    if (!JSON.parse(body).stream) return [200, { choices: [{ message }] }];
    const part = JSON.stringify({ choices: [{ delta: message }] });
    return [200, `data: ${part}\n\ndata: [DONE]\n\n`];
  });
  const env = {
    PH_LIVE_OPENROUTER_API_KEY: key,
    PH_LIVE_OPENROUTER_MODEL: model,
    PH_LIVE_OPENROUTER_URL: url,
  };
  await run("ai", env, 6);
}

async function oauth() {
  const seconds = 5;
  const secret = randomUUID();
  const codes = new Map();
  let refresh;
  let ends;
  let refreshed = false;
  const url = await service(({ pathname, searchParams }, body, headers) => {
    if (pathname === "/authorize") {
      const code = randomUUID();
      codes.set(code, searchParams);
      const back = new URL(searchParams.get("redirect_uri"));
      back.searchParams.set("code", code);
      back.searchParams.set("state", searchParams.get("state"));
      return [200, { back }];
    }
    const form = new URLSearchParams(body);
    const basic = Buffer.from(`client:${secret}`).toString("base64");
    const known =
      headers.authorization === `Basic ${basic}` ||
      (form.get("client_id") === "client" &&
        form.get("client_secret") === secret);
    if (pathname !== "/token" || !known)
      return [401, { error: "invalid_client" }];
    if (form.get("grant_type") === "refresh_token") {
      if (form.get("refresh_token") !== refresh)
        return [400, { error: "invalid_grant" }];
      refreshed ||= Date.now() >= ends;
    } else {
      const asked = codes.get(form.get("code"));
      codes.delete(form.get("code"));
      const challenge = createHash("sha256")
        .update(form.get("code_verifier") ?? "")
        .digest("base64url");
      if (
        asked?.get("redirect_uri") !== form.get("redirect_uri") ||
        asked.get("code_challenge") !== challenge
      )
        return [400, { error: "invalid_grant" }];
    }
    refresh = randomUUID();
    ends = Date.now() + seconds * 1000;
    return [
      200,
      {
        access_token: randomUUID(),
        refresh_token: refresh,
        expires_in: seconds,
        token_type: "Bearer",
      },
    ];
  });
  const env = {
    PH_LIVE_OAUTH_AUTH_URL: `${url}/authorize`,
    PH_LIVE_OAUTH_TOKEN_URL: `${url}/token`,
    PH_LIVE_OAUTH_CLIENT_ID: "client",
    PH_LIVE_OAUTH_CLIENT_SECRET: secret,
    PH_LIVE_OAUTH_SCOPES: "read",
    PH_LIVE_OAUTH_PORT: "0",
  };
  await run("oauth", env, 3, async (page) => {
    const { back } = await (await fetch(page)).json();
    // The page asks first, and only its button ends the sign-in.
    assert.match(
      await (await fetch(back)).text(),
      /name="confirm" value="yes"/,
    );
    const body = new URLSearchParams({ confirm: "yes" });
    const pressed = await fetch(back, { method: "POST", body });
    assert.match(await pressed.text(), /<h1>Connected</);
  });
  assert(refreshed, "No refresh after the end of a token");
}

async function renown() {
  const wallet = privateKeyToAccount(generatePrivateKey());
  const { address } = wallet;
  const sessions = new Set();
  const credentials = new Map();
  const url = await service(({ pathname, searchParams }) => {
    const session = pathname.split("/api/console/session/")[1];
    if (session)
      return [
        200,
        sessions.has(session)
          ? { status: "ready", did: `did:pkh:eip155:1:${address}` }
          : { status: "pending" },
      ];
    const credential = credentials.get(searchParams.get("appId"));
    if (pathname === "/api/auth/credential" && credential)
      return [200, { credential }];
  });
  await run("renown", { PH_LIVE_RENOWN_URL: url }, 4, async (page) => {
    const { searchParams } = new URL(page);
    const appId = searchParams.get("connect");
    const credential = await buildAndSignCredential({
      address,
      chainId: 1,
      app: "ph-cli",
      appId,
      signTypedData: (args) => wallet.signTypedData(args),
    });
    credentials.set(appId, credential);
    sessions.add(searchParams.get("session"));
  });
}

async function s3() {
  const image =
    process.env.PH_TEST_MINIO_IMAGE ?? "cgr.dev/chainguard/minio:latest";
  const name = `ph-live-${randomUUID()}`;
  const docker = (...args) =>
    execFileSync("docker", args, { encoding: "utf8" }).trim();
  const user = randomUUID();
  const secret = randomUUID();
  undo.push(() => docker("rm", "--force", "--volumes", name));
  docker(
    ...["run", "--detach", "--name", name, "--publish", "127.0.0.1::9000"],
    ...["--env", `MINIO_ROOT_USER=${user}`],
    ...["--env", `MINIO_ROOT_PASSWORD=${secret}`],
    // A folder in the storage of MinIO is a bucket.
    ...["--entrypoint", "/bin/sh", image, "-c"],
    "mkdir -p /tmp/data/checks && exec minio server /tmp/data",
  );
  const url = `http://${docker("port", name, "9000").split("\n")[0]}`;
  for (let tries = 0; ; tries++)
    try {
      if ((await fetch(`${url}/minio/health/live`)).ok) break;
    } catch (error) {
      assert(tries < 60, error);
      await delay(500);
    }
  const env = {
    PH_LIVE_S3_BUCKET: "checks",
    PH_LIVE_S3_REGION: "us-east-1",
    PH_LIVE_S3_ACCESS_KEY_ID: user,
    PH_LIVE_S3_SECRET_ACCESS_KEY: secret,
    PH_LIVE_S3_ENDPOINT: url,
    PH_LIVE_S3_PATH_STYLE: "true",
  };
  await run("s3", env, 5);
}

try {
  const checks = [ai(), oauth(), renown()];
  if (process.argv.includes("--s3")) checks.push(s3());
  for (const script of ["ai", "oauth", "renown", "s3"])
    checks.push(run(script, {}, 0));
  const problems = (await Promise.allSettled(checks))
    .filter(({ status }) => status === "rejected")
    .map(({ reason }) => reason);
  if (problems.length) throw new AggregateError(problems, problems.join("\n"));
} finally {
  for (const step of undo.reverse()) step();
}
