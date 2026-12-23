// Exercise the installed tools over HTTP, outside the Rust test harness.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import {
  mkdtempSync,
  mkdirSync,
  rmSync,
  readFileSync,
  writeFileSync,
  copyFileSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { createHash, randomBytes } from "node:crypto";
import { createInterface } from "node:readline";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { requestStop } from "@powerhousedao/host-core";
import {
  createRemoteAttachmentService,
  AttachmentAlreadyExists,
} from "@powerhousedao/reactor-attachments";
const dir = mkdtempSync(join(tmpdir(), "ph-deployment-"));
const binaries = resolve("target/debug");
const env = Object.fromEntries(
  Object.entries(process.env).filter(([k]) =>
    /^(PATH|SystemRoot|LANG|TMPDIR|TEMP|TMP|LD_LIBRARY_PATH|DYLD_LIBRARY_PATH)$/i.test(
      k,
    ),
  ),
);
// The optional test fixture supplies only a port. Never forward workstation
// AWS settings, real account credentials or a non-loopback endpoint.
const s3 = process.env.PH_TEST_S3_LOOPBACK_PORT;
if (s3) {
  assert(/^\d+$/.test(s3) && Number(s3) > 0 && Number(s3) < 65536);
  Object.assign(env, {
    AWS_ACCESS_KEY_ID: "local",
    AWS_SECRET_ACCESS_KEY: "test",
    AWS_REGION: "us-east-1",
    AWS_ALLOW_HTTP: "true",
    AWS_ENDPOINT: "http://127.0.0.1:" + s3,
  });
}
const file = (name) => join(dir, name);
const pass = randomBytes(24).toString("hex") + "\n";
const text = (program, args, input) =>
  execFileSync(join(binaries, program), args, {
    cwd: dir,
    env,
    input,
    timeout: 30000,
    stdio: ["pipe", "pipe", "pipe"],
  }).toString();
const run = (...args) => JSON.parse(text(...args));
const ph = (profile, ...args) =>
  run(
    "ph-rs",
    ["--data-dir", file(profile), ...args],
    args.includes("--password-stdin") ? pass : undefined,
  );
const client = (...args) => ph("client", ...args);
const server = (...args) => ph("server", ...args);
const bearer = (audience) => {
  const args = ["access-token", "--expiry", "60s", "--audience", audience];
  return text("ph-rs", ["--data-dir", file("client"), ...args]).trimEnd();
};
const config = file("switchboard.json");
const start = async () => {
  const child = spawn(join(binaries, "ph-switchboard"), ["--config", config], {
    cwd: dir,
    env,
    stdio: ["ignore", "pipe", "inherit"],
  });
  const exited = once(child, "exit");
  const input = createInterface({ input: child.stdout });
  try {
    const [line] = await Promise.race([
      once(input, "line", { signal: AbortSignal.timeout(30000) }),
      exited.then(([code]) => {
        throw Error("premature server exit " + code);
      }),
    ]);
    const { url } = JSON.parse(line);
    return {
      url,
      stop: async () => {
        await requestStop(child.pid);
        const signal = new AbortController();
        try {
          const [code] = await Promise.race([
            exited,
            delay(30000, null, { signal: signal.signal }).then(() => {
              child.kill("SIGKILL");
              throw Error("shutdown timeout");
            }),
          ]);
          assert.equal(code, 0);
        } finally {
          signal.abort();
        }
      },
    };
  } catch (error) {
    child.kill("SIGKILL");
    throw error;
  } finally {
    input.close();
  }
};
let active;
try {
  const { account } = client("identity", "create", "--password-stdin");
  const proof = client("identity", "credential");
  writeFileSync(file("client.json"), JSON.stringify(proof), { mode: 0o600 });
  server("identity", "grant", file("client.json"));
  const {
    header: { id: drive },
  } = server("drive", "create", "Workspace");
  const {
    header: { id },
  } = server(
    "document",
    "create",
    "lab/sprint",
    "Private plan",
    "--drive",
    drive,
  );
  const settings = {
    node: {
      dataDir: "server",
      examples: true,
      issuedCredentials: ["client.json"],
    },
    server: { port: 0, prefix: "/team" },
    attachments: s3 ? { bucket: "ph-original" } : { directory: "assets" },
    authorization: {
      policy: "ADMIN_ONLY",
      admins: [account.address],
      requireAuthenticatedCaller: true,
      audience: "team-server",
    },
  };
  writeFileSync(config, JSON.stringify(settings));
  run("ph-switchboard", ["--config", config, "--check"]);
  active = await start();
  const link = active.url + "/d/" + drive;
  const token = "Bearer " + bearer("team-server");
  const query = async (bearer) => {
    const res = await fetch(active.url + "/graphql/r", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(bearer ? { authorization: bearer } : {}),
      },
      body: JSON.stringify({
        query: "query($id:String!){document(idOrSlug:$id){document{id state}}}",
        variables: { id },
      }),
    });
    return { status: res.status, text: await res.text() };
  };
  const denied = async (auth) => {
    const res = await query(auth);
    assert([401, 403].includes(res.status), JSON.stringify(res));
    assert(!res.text.includes("Private plan") && !res.text.includes(id));
  };
  await denied();
  await denied("Bearer " + bearer("other"));
  const bytes = Buffer.alloc(11 * 1024 * 1024, 78);
  const hash = createHash("sha256").update(bytes).digest("hex");
  const reservations = active.url + "/attachments/reservations";
  const reservation = await fetch(reservations, {
    method: "POST",
    headers: { authorization: token, "content-type": "application/json" },
    body: JSON.stringify({
      fileName: "image.bin",
      mimeType: "application/octet-stream",
      clientHash: hash,
      sizeBytes: bytes.length,
    }),
  });
  const reserved = await reservation.json();
  assert.equal(reservation.status, 201, JSON.stringify(reserved));
  const upload = await fetch(reservations + "/" + reserved.reservationId, {
    method: "PUT",
    headers: { authorization: token },
    body: bytes,
  });
  assert.equal(upload.status, 200, await upload.text());
  const sync = () =>
    client(
      "sync",
      "--channel",
      "team",
      link,
      "--authenticated",
      "--audience",
      "team-server",
      "--timeout",
      "10",
    );
  sync();
  assert.equal(client("doctor").verifiedDocuments, 2);
  client("document", "apply", id, "SET_GOAL", '{"goal":"Delivered offline"}');
  const child = client(
    "document",
    "create",
    "lab/sprint",
    "Release",
    "--drive",
    drive,
  ).header.id;
  sync();
  const edited = await query(token);
  assert.equal(edited.status, 200, edited.text);
  const result = JSON.parse(edited.text);
  assert(!result.errors, edited.text);
  assert.equal(
    result.data.document.document.state.global.goal,
    "Delivered offline",
  );
  server("identity", "revoke", account.address, account.appKey);
  await denied(token);
  assert.throws(sync, /401|403|unauthorized|denied|[Aa]uthentication/);
  await active.stop();
  active = undefined;
  assert.equal(
    server("document", "get", id).state.global.goal,
    "Delivered offline",
  );
  assert.equal(server("document", "get", child).header.name, "Release");
  assert(server("drive", "list", drive).some((item) => item.id === child));
  const admin = (...args) =>
    run("ph-rs", ["--switchboard-config", config, ...args]);
  const snapshot = admin("backup", file("backup"));
  assert.equal(snapshot.includesApplicationKey, false);
  assert.equal(snapshot.attachments, 1);
  mkdirSync(file("restored"), { mode: 0o700 });
  copyFileSync(file("server/app-key.der"), file("restored/app-key.der"));
  const original =
    "backup/attachments/content/" + hash.slice(0, 2) + "/" + hash;
  assert.deepEqual(readFileSync(file(original)), bytes);
  const restored = "recovered-content/content/" + hash.slice(0, 2);
  const target = file(restored + "/" + hash);
  settings.node.dataDir = "restored";
  settings.attachments = { directory: "recovered-content" };
  writeFileSync(config, JSON.stringify(settings));
  const restore = () => admin("restore", file("backup"));
  writeFileSync(file(original), Buffer.alloc(bytes.length));
  assert.throws(restore, /checksum mismatch/);
  writeFileSync(file(original), bytes);
  mkdirSync(file(restored), { recursive: true });
  writeFileSync(target, Buffer.alloc(bytes.length));
  assert.throws(restore, /checksum mismatch/);
  assert.equal(readFileSync(target)[0], 0);
  rmSync(target);
  assert.equal(restore().sameIdentity, true);
  assert.deepEqual(readFileSync(target), bytes);
  if (s3) {
    settings.node.dataDir = "restored-s3";
    settings.attachments = { bucket: "ph-restored" };
    writeFileSync(config, JSON.stringify(settings));
    assert.equal(restore().attachments, 1);
    assert.equal(admin("doctor").verifiedDocuments, 3);
    Object.assign(env, {
      PH_ATTACHMENT_STORAGE: "s3",
      PH_ATTACHMENT_S3_REGION: "us-east-1",
      PH_ATTACHMENT_S3_ENDPOINT: env.AWS_ENDPOINT,
      PH_ATTACHMENT_S3_BUCKET: "ph-direct",
      PH_ATTACHMENT_S3_ACCESS_KEY_ID: "local",
      PH_ATTACHMENT_S3_SECRET_ACCESS_KEY: "test",
      PH_ATTACHMENT_S3_FORCE_PATH_STYLE: "true",
      PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS: "900",
      PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS: "175",
      S3_ATTACHMENT_PREFIX: "tenant/private///",
    });
    for (const name of Object.keys(env))
      if (name.startsWith("AWS_")) delete env[name];
    settings.attachments = {};
    // Reuse an issued credential, with a fresh application data root and no
    // metadata left over from the AWS profile.
    settings.node.dataDir = "direct";
    const standalone = (...params) => ph("direct", ...params);
    standalone("identity", "grant", file("client.json"));
    const fileDoc = standalone("document", "create", "lab/files", "File index")
      .header.id;
    const ref = "attachment://v1:" + hash;
    standalone(
      "document",
      "apply",
      fileDoc,
      "ADD_FILE",
      JSON.stringify({ name: "image.bin", attachment: ref }),
    );
    writeFileSync(config, JSON.stringify(settings));
    active = await start();
    const remote = () =>
      createRemoteAttachmentService({
        remoteUrl: active.url,
        jwtHandler: async () => bearer("team-server"),
      });
    const options = {
      fileName: "image.bin",
      mimeType: "application/octet-stream",
      sizeBytes: bytes.length,
      clientHash: hash,
    };
    await assert.rejects(
      remote().reserve({
        fileName: "none",
        mimeType: "application/octet-stream",
      }),
    );
    const bad = await remote().reserve(options);
    // A weak emulator may accept the wrong bytes. Even then the Reactor
    // may only expose independently verified content as available.
    const wrong = await fetch(bad.uploadTarget.url, {
      method: "PUT",
      headers: bad.uploadTarget.headers,
      body: Buffer.alloc(bytes.length, 99),
    });
    if (wrong.ok) {
      const badResult = await remote()
        .stat(ref, { documentId: fileDoc })
        .catch(() => null);
      assert.notEqual(badResult?.status, "available");
    }
    const handle = await remote().reserve(options);
    assert.equal(handle.uploadTarget.kind, "presigned-put");
    const target = new URL(handle.uploadTarget.url);
    assert.equal(target.searchParams.get("X-Amz-Expires"), "900");
    assert.match(
      target.searchParams.get("X-Amz-SignedHeaders"),
      /^content-length;content-type;host;x-amz-checksum-sha256$/,
    );
    assert.equal(
      handle.uploadTarget.headers["x-amz-checksum-sha256"],
      Buffer.from(hash, "hex").toString("base64"),
    );
    assert.equal(
      (await remote().stat(ref, { documentId: fileDoc })).status,
      "pending",
    );
    const sent = await handle.send(
      new Blob([bytes], { type: options.mimeType }),
    );
    assert.equal(sent.hash, hash);
    await active.stop();
    active = undefined;
    // The provider never calls the server back. Recovery and backup must
    // recognize completed objects even before the next client read.
    const backedUp = admin("backup", file("direct-backup"));
    assert.equal(backedUp.attachments, 1);
    active = await start();
    assert.equal(
      (await remote().stat(ref, { documentId: fileDoc })).status,
      "available",
    );
    await assert.rejects(
      remote().getDownloadTarget(ref, { documentId: "no-such-document" }),
    );
    const link = await remote().getDownloadTarget(ref, {
      documentId: fileDoc,
      expiresIn: 1000,
    });
    assert.equal(link.kind, "presigned-get");
    const url = new URL(link.url);
    assert.equal(
      url.pathname,
      "/ph-direct/tenant/private/" +
        hash.slice(0, 2) +
        "/" +
        hash.slice(2, 4) +
        "/" +
        hash,
    );
    assert.equal(url.searchParams.get("X-Amz-Expires"), "175");
    const binary = await remote().get(ref, { documentId: fileDoc });
    assert.deepEqual(
      Buffer.from(await new Response(binary.body).arrayBuffer()),
      bytes,
    );
    await assert.rejects(remote().reserve(options), AttachmentAlreadyExists);
    console.log(
      "PASS  TypeScript SDK, checksum-bound S3 PUT, restart before confirmation, scoped presigned GET, deduplication and TTL cap",
    );
  }
  assert.equal(ph("restored", "doctor").verifiedDocuments, 3);
  assert.equal(
    ph("restored", "document", "get", id).state.global.goal,
    "Delivered offline",
  );
  console.log(
    "PASS  CLI wallet, authorization, protected drive link, offline edit, revocation, recovery across storage roots and corrupted attachment refusal",
  );
} finally {
  if (active) await active.stop();
  rmSync(dir, { recursive: true, force: true });
}
