// Direct uploads and downloads through a real bucket. Use an empty test bucket
// and a key that can only read, write, list and delete there.
import assert from "node:assert/strict";
import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { createRemoteAttachmentService } from "@powerhousedao/reactor-attachments";
import { access, live } from "./live.mjs";

const env = access({
  needs: [
    "PH_LIVE_S3_BUCKET",
    "PH_LIVE_S3_REGION",
    "PH_LIVE_S3_ACCESS_KEY_ID",
    "PH_LIVE_S3_SECRET_ACCESS_KEY",
  ],
  // For a service other than AWS.
  optional: ["PH_LIVE_S3_ENDPOINT", "PH_LIVE_S3_PATH_STYLE"],
  secret: ["PH_LIVE_S3_ACCESS_KEY_ID", "PH_LIVE_S3_SECRET_ACCESS_KEY"],
});
const bucket = env.PH_LIVE_S3_BUCKET;
const region = env.PH_LIVE_S3_REGION;
const endpoint =
  env.PH_LIVE_S3_ENDPOINT ?? `https://s3.${region}.amazonaws.com`;
const pathStyle = env.PH_LIVE_S3_PATH_STYLE === "true";
const prefix = `ph-live-${randomUUID()}`;
const sha256 = (data) => createHash("sha256").update(data).digest("hex");

/** A request of this script itself, for the cleanup. */
function request(method, key = "", query = {}) {
  const url = new URL(endpoint);
  if (pathStyle) url.pathname = `/${bucket}/${key}`;
  else {
    url.hostname = `${bucket}.${url.hostname}`;
    url.pathname = `/${key}`;
  }
  const time = new Date().toISOString().replace(/[-:]|\.\d+/g, "");
  const scope = `${time.slice(0, 8)}/${region}/s3/aws4_request`;
  const parameters = Object.entries({
    ...query,
    "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
    "X-Amz-Credential": `${env.PH_LIVE_S3_ACCESS_KEY_ID}/${scope}`,
    "X-Amz-Date": time,
    "X-Amz-Expires": "60",
    "X-Amz-SignedHeaders": "host",
  })
    .map((pair) => pair.map(encodeURIComponent).join("="))
    .sort()
    .join("&");
  const text = `${method}\n${url.pathname}\n${parameters}\nhost:${url.host}\n\nhost\nUNSIGNED-PAYLOAD`;
  const sign = (secret, data) =>
    createHmac("sha256", secret).update(data).digest();
  const key4 = scope
    .split("/")
    .reduce(sign, "AWS4" + env.PH_LIVE_S3_SECRET_ACCESS_KEY);
  const signature = sign(
    key4,
    `AWS4-HMAC-SHA256\n${time}\n${scope}\n${sha256(text)}`,
  ).toString("hex");
  url.search = `${parameters}&X-Amz-Signature=${signature}`;
  return fetch(url, { method });
}
async function stored() {
  const answer = await request("GET", "", { "list-type": "2", prefix });
  const text = await answer.text();
  assert(answer.ok, text);
  return [...text.matchAll(/<Key>([^<]+)<\/Key>/g)].map(([, key]) => key);
}

await live("S3", async (context) => {
  const { administrator, json, start, step, undo } = context;
  undo(`the objects below ${prefix}/ in the bucket`, async () => {
    for (const key of await stored())
      assert((await request("DELETE", key)).ok, key);
    assert.deepEqual(await stored(), []);
  });
  const { address, token } = await administrator();
  const server = (...args) => json(["--data-dir", "server", ...args]);
  const doc = (await server("document", "create", "lab/files", "Files")).header
    .id;
  const attach = (name, hash) =>
    server(
      ...["document", "apply", doc, "ADD_FILE"],
      JSON.stringify({ name, attachment: `attachment://v1:${hash}` }),
    );
  const file = (size) => {
    const bytes = randomBytes(size);
    return { bytes, hash: sha256(bytes), size };
  };
  const large = file(100 * 1000 * 1000);
  const small = file(1000);
  const late = file(1000);
  await attach("large.bin", large.hash);
  await attach("small.bin", small.hash);
  await attach("late.bin", late.hash);
  const settings = {
    node: { dataDir: "server", examples: true },
    // The first look at a file moves it to its place in the bucket.
    server: { port: 0, requestSeconds: 900 },
    authorization: { policy: "ADMIN_ONLY", admins: [address] },
  };
  const run = (seconds) =>
    start(settings, {
      PH_ATTACHMENT_STORAGE: "s3",
      PH_ATTACHMENT_S3_BUCKET: bucket,
      PH_ATTACHMENT_S3_REGION: region,
      PH_ATTACHMENT_S3_ACCESS_KEY_ID: env.PH_LIVE_S3_ACCESS_KEY_ID,
      PH_ATTACHMENT_S3_SECRET_ACCESS_KEY: env.PH_LIVE_S3_SECRET_ACCESS_KEY,
      PH_ATTACHMENT_S3_FORCE_PATH_STYLE: String(pathStyle),
      PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS: String(seconds),
      PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS: "900",
      S3_ATTACHMENT_PREFIX: prefix,
      PH_ATTACHMENT_S3_ENDPOINT: endpoint,
    });
  let active = await run(900);
  const remote = () =>
    createRemoteAttachmentService({
      remoteUrl: active.url,
      jwtHandler: () => Promise.resolve(token),
    });
  const reserve = ({ hash, size }) =>
    remote().reserve({
      fileName: "file.bin",
      mimeType: "application/octet-stream",
      sizeBytes: size,
      clientHash: hash,
    });
  const put = ({ uploadTarget: { url, headers } }, body) =>
    fetch(url, { method: "PUT", headers, body });
  const status = async ({ hash }) =>
    (await remote().stat(`attachment://v1:${hash}`, { documentId: doc }))
      .status;
  const link = ({ hash }, expiresIn) =>
    remote().getDownloadTarget(`attachment://v1:${hash}`, {
      documentId: doc,
      expiresIn,
    });
  const seconds = async (action) => {
    const before = performance.now();
    await action();
    return `${((performance.now() - before) / 1000).toFixed(1)} s`;
  };

  await step("A file of 100 MB goes up", async () => {
    const handle = await reserve(large);
    const time = await seconds(async () => {
      const answer = await put(handle, large.bytes);
      assert(answer.ok, await answer.text());
    });
    assert.equal(await status(large), "available");
    return time;
  });
  await step("The same 100 MB come down", () =>
    seconds(async () => {
      const answer = await fetch((await link(large)).url);
      assert(answer.ok);
      const bytes = Buffer.from(await answer.arrayBuffer());
      assert.equal(sha256(bytes), large.hash);
    }),
  );
  await step("The bucket refuses other bytes and another size", async () => {
    const handle = await reserve(small);
    for (const size of [small.size, small.size + 1])
      assert(!(await put(handle, randomBytes(size))).ok);
    assert.equal(await status(small), "pending");
    assert((await put(handle, small.bytes)).ok);
    assert.equal(await status(small), "available");
  });
  await step("An expired download link is refused", async () => {
    const { url } = await link(small, 3);
    assert((await fetch(url)).ok);
    await delay(6000);
    assert.equal((await fetch(url)).status, 403);
  });
  await active.stop();
  active = await run(3);
  await step("An expired upload link is refused, a new one works", async () => {
    const old = await reserve(late);
    await delay(6000);
    const answer = await put(old, late.bytes);
    assert.equal(answer.status, 403, await answer.text());
    assert((await put(await reserve(late), late.bytes)).ok);
    assert.equal(await status(late), "available");
  });
});
