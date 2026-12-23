// Sign in `ph-rs` with the key of the TypeScript tools and the console page of
// a Renown service, and use its token on the authentication of TypeScript.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import {
  NodeKeyStorage,
  RenownCryptoBuilder,
  buildAndSignCredential,
  consoleLogin,
} from "@renown/sdk/node";
import {
  AuthService,
  createRenownCredentialVerifier,
} from "@powerhousedao/reactor-api";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";

const wallet = privateKeyToAccount(generatePrivateKey());
const { address } = wallet;
const folder = mkdtempSync(join(tmpdir(), "ph-sign-in-"));

// The console page and the credentials of a Renown service.
const sessions = new Set();
const credentials = new Map();
const renown = createServer((req, res) => {
  const url = new URL(req.url, "http://renown");
  const session = url.pathname.split("/api/console/session/")[1];
  let answer;
  if (session)
    answer = sessions.has(session)
      ? { status: "ready", did: `did:pkh:eip155:1:${address}` }
      : { status: "pending" };
  else if (url.pathname === "/api/auth/credential")
    answer = { credential: credentials.get(url.searchParams.get("appId")) };
  res.statusCode = answer ? 200 : 404;
  res.setHeader("content-type", "application/json");
  res.end(JSON.stringify(answer ?? { error: "not found" }));
}).listen(0, "127.0.0.1");
await once(renown, "listening");
const renownUrl = `http://127.0.0.1:${renown.address().port}`;

/** The user approves the app key that the page names. */
async function approve(page) {
  const url = new URL(page);
  assert.equal(url.origin + url.pathname, renownUrl + "/console");
  const did = url.searchParams.get("connect");
  credentials.set(
    did,
    await buildAndSignCredential({
      address,
      chainId: 1,
      app: "ph-cli",
      appId: did,
      signTypedData: (args) => wallet.signTypedData(args),
    }),
  );
  sessions.add(url.searchParams.get("session"));
}
async function ph(args, onError = () => {}) {
  const env = Object.entries(process.env).filter(([k]) => !k.startsWith("PH_"));
  const child = spawn(
    resolve("target/debug/ph-rs"),
    ["--data-dir", "data", ...args],
    {
      cwd: folder,
      env: Object.fromEntries(env),
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  const closed = once(child, "close");
  let [output, error] = ["", ""];
  child.stdout.on("data", (part) => (output += part));
  child.stderr.on("data", (part) => onError((error += part)));
  assert.equal((await closed)[0], 0, error);
  return output;
}

try {
  const file = join(folder, ".keypair.json");
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new NodeKeyStorage(file))
    .build();
  const source = readFileSync(file);
  await ph(["identity", "import-key", file]);
  const status = JSON.parse(await ph(["identity", "status"]));
  assert.equal(status.account.appKey, keys.did);
  assert.deepEqual(readFileSync(file), source);

  const auth = new AuthService({
    enabled: true,
    admins: [address],
    credentialVerificationCacheTtlMs: 0,
    verifyCredential: await createRenownCredentialVerifier({ renownUrl }),
  });
  let page;
  const login = JSON.parse(
    await ph(
      ["identity", "login", "--no-browser", "--renown", renownUrl],
      (text) => {
        const line = /^ *(http:\S+)$/m.exec(text);
        if (page || !line) return;
        page = line[1];
        void approve(page);
      },
    ),
  );
  assert.equal(login.mode, "wallet");
  assert.equal(login.account.address.toLowerCase(), address.toLowerCase());

  // The TypeScript SDK opens the same page for the same key.
  let expected;
  await consoleLogin(
    { did: keys.did, login: (did) => Promise.resolve(did) },
    { renownUrl, open: (url) => approve((expected = url)) },
  );
  const shape = (text) => {
    const url = new URL(text);
    assert.match(url.searchParams.get("session"), /^[0-9a-f-]{36}$/);
    url.searchParams.set("session", "");
    return url.href;
  };
  assert.equal(shape(page), shape(expected));

  const raw = (await ph(["token", "--raw", "--expiry", "1h"])).trimEnd();
  const accepted = async () => {
    const result = await auth.verifyBearer(`Bearer ${raw}`);
    return !(result instanceof Response) && result.user?.address;
  };
  assert.equal((await accepted()).toLowerCase(), address.toLowerCase());
  credentials.clear();
  assert.equal(await accepted(), false);

  // The guide moves a sign-in of the TypeScript tools with `identity bind`.
  await approve(page);
  const stored = { user: { credential: credentials.get(keys.did) } };
  writeFileSync(
    join(folder, "credential.json"),
    JSON.stringify(stored.user.credential),
  );
  await ph(["identity", "logout"]);
  const bound = JSON.parse(await ph(["identity", "bind", "credential.json"]));
  assert.equal(bound.mode, "wallet");
  console.log(
    "PASS ph-rs signs in on the console page with the key of the TypeScript tools, and a TypeScript server accepts its token",
  );
} finally {
  renown.close();
  renown.closeAllConnections();
  rmSync(folder, { recursive: true, force: true });
}
