// The log, the counters, the metrics, the traces and the error reports of the
// Worker. A server on this computer stands in for the collector and for the
// service with the Sentry protocol.
//   node crates/ph-worker/tests/telemetry.mjs
import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { check, finish, OPEN, renown, until } from "./harness.mjs";

const SECRET = `s3cret-${randomBytes(16).toString("hex")}`;
/** The lines that entry.mjs writes itself. */
const OWN = /^(start|alarm (set|began|ended))$/;

/** The values of `/metrics` by their names with labels. */
async function metrics(host) {
  const headers = { authorization: `Bearer ${SECRET}` };
  const answer = await host.fetch("/metrics", { headers });
  const text = await answer.text();
  assert.equal(answer.status, 200, text);
  const lines = text.split("\n").filter((line) => line && line[0] !== "#");
  return Object.fromEntries(
    lines.map((line) => {
      const at = line.lastIndexOf(" ");
      return [line.slice(0, at), Number(line.slice(at + 1))];
    }),
  );
}
/** Waits until nothing keeps the object awake. */
const quiet = (host) =>
  until("the end of all work", async () => (await host.usage()).timers === 0);
/** Lets the object sleep. The first request after it starts a new program. */
async function sleep(host) {
  await quiet(host);
  const { number } = await host.usage();
  // The platform waits for ten seconds. A slow computer gets another try.
  for (let n = 1; n < 4; n++) {
    await delay(12_000 * n);
    if ((await host.usage()).number > number) return;
  }
  throw Error("the object does not sleep");
}

/** Answers each request with 200 and keeps it. */
async function services() {
  const got = [];
  const server = createServer(
    { keepAliveTimeout: 0 },
    async (request, answer) => {
      const chunks = await request.toArray();
      const body = Buffer.concat(chunks).toString();
      got.push({ to: request.headers.host + request.url, request, body });
      answer.end("{}");
    },
  );
  await once(server.listen(0, "127.0.0.1"), "listening");
  return {
    got,
    port: server.address().port,
    close: () => server.close(),
    /** The bodies of the requests to this address. */
    bodies: (to) => got.filter((one) => one.to === to).map(({ body }) => body),
  };
}

/** `token` is the one of an administrator, who may also store files. */
const read = (token) => async (host) => {
  host.headers = { authorization: token };
  const id = await host.create();
  await host.edit(id, "Private");
  const headers = { authorization: `Bearer ${SECRET}` };
  const paths = [`/webhooks/${SECRET}`, `/nothing/${SECRET}?token=${SECRET}`];
  for (const path of ["/health", ...paths])
    await (await host.fetch(path, { headers })).text();
  // The front Worker moves the bytes of a file, so it writes these lines.
  const reserved = await host.fetch("/attachments/reservations", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ fileName: "private.txt", mimeType: "text/plain" }),
  });
  const { reservationId } = await reserved.json();
  const upload = `/attachments/reservations/${reservationId}`;
  const stored = await host.fetch(upload, { method: "PUT", body: "file" });
  const { hash } = await stored.json();
  // Only a document that names the file lets somebody read it.
  const made = await host.query(
    `mutation { Files { createDocument(name: "Files") { id } } }`,
  );
  const holder = made.Files.createDocument.id;
  await host.query(`mutation { Files { addFile(documentIdOrSlug: "${holder}",
    input: { name: "file", attachment: "attachment://v1:${hash}" }) { id } } }`);
  const download = `/attachments/${hash}?documentId=${holder}`;
  assert.equal(await host.text(download), "file");
  await (await host.fetch("/test/panic")).text();
  assert.equal(await host.text("/health"), "OK");

  const log = host.server.log();
  const rest = log.split("\n").filter((line) => line && !OWN.test(line));
  const requests = [];
  for (const line of rest) {
    // The runtime itself also tells about the error that ended the object.
    if (!line.startsWith("{") && !line.includes("target")) {
      assert.match(line, /panicked|exception|stack|abort/i);
      continue;
    }
    const entry = JSON.parse(line);
    for (const name of ["level", "target", "message"])
      assert.equal(typeof entry[name], "string", line);
    if (entry.target !== "ph_worker::request") continue;
    const { method, route, status, ms } = entry;
    assert.equal(entry.message, `${method} ${route} ${status}`);
    assert(Number.isInteger(ms), line);
    requests.push(entry.message);
  }
  const both = "/attachments/reservations";
  assert.deepEqual(requests, [
    "POST /graphql 200",
    "POST /graphql 200",
    "GET /health 200",
    ...requests.slice(3, 5),
    `POST ${both} 201`,
    `PUT ${both}/{id} ${stored.status}`,
    "POST /graphql 200",
    "POST /graphql 200",
    "GET /attachments/{hash} 200",
    "GET (no answer) 503",
    "GET /health 200",
  ]);
  for (const one of requests.slice(3, 5)) assert.match(one, /^GET .* 40\d$/);
  const signature = token.slice(-40);
  for (const secret of [
    ...[SECRET, signature, "Private", "private.txt", id, reservationId],
  ])
    assert(!log.includes(secret), `the log has ${secret}: ${log}`);

  // The program cannot tell the memory of a process.
  const { errors } = await host.ask(
    `mutation { inspectionSetMemoryTelemetry(enabled: true) }`,
    {},
    { path: "/graphql/inspection-admin" },
  );
  assert.match(errors[0].message, /no memory telemetry/);
};
const lines = renown((url, address, authorization) => {
  const settings = {
    ...OPEN,
    node: { ...OPEN.node, renown: { source: "rest", url } },
    server: { inspectionAdmin: true },
    authorization: { policy: "ADMIN_ONLY", admins: [address] },
  };
  return check("One line for each request", settings, read(authorization));
});

const counters = check(
  "Counters after a sleep and an end",
  OPEN,
  async (host) => {
    const wrong = { authorization: "Bearer wrong" };
    const refused = await host.fetch("/metrics", { headers: wrong });
    assert.equal(refused.status, 403);
    await quiet(host);
    const before = await host.usage();
    const began = Date.now();
    for (let n = 0; n < 20; n++) await host.text("/health");
    // Each pause of a slow computer can cost one more.
    const most = 2 + Math.floor((Date.now() - began) / 1000);
    await quiet(host);
    const after = await host.usage();
    assert.equal(after.alarms, before.alarms, "a counter moved the alarm");
    const rows = after.written - before.written;
    assert(rows <= most, `20 requests wrote ${rows} rows`);
    const id = await host.create();
    // With the refused one, and the one that asks.
    const seen = await metrics(host);
    assert.equal(seen.powerhouse_http_requests_total, 23);
    assert.equal(seen.powerhouse_starts_total, 1);
    assert.equal(seen.powerhouse_careful, 0);
    assert.equal(seen.powerhouse_database_limit_bytes, 1e10);
    assert(seen.powerhouse_database_size_bytes > 10_000);
    const [jobs, written] = [
      "powerhouse_jobs_completed_total",
      "powerhouse_database_rows_written_total",
    ].map((name) => seen[name]);
    assert(jobs > 0 && written > 0);

    await sleep(host);
    const awake = await metrics(host);
    assert.equal(awake.powerhouse_http_requests_total, 24);
    assert.equal(awake.powerhouse_starts_total, 2);
    assert.equal(awake.powerhouse_jobs_completed_total, jobs);
    assert(awake.powerhouse_database_rows_written_total >= written);

    await host.read(id);
    await quiet(host);
    await host.restart();
    const last = await metrics(host);
    assert.equal(last.powerhouse_http_requests_total, 26);
    assert.equal(last.powerhouse_starts_total, 3);
  },
  { PH_METRICS_TOKEN: SECRET },
);

const sent = check(
  "Telemetry and error reports",
  {
    ...OPEN,
    telemetry: { endpoint: "http://collector.test", intervalMs: 1000 },
  },
  async (host) => {
    const service = await services();
    try {
      host.meet(service.port);
      await host.restart();
      const [traces, values] = ["traces", "metrics"].map(
        (kind) => () =>
          service.bodies(`collector.test/v1/${kind}`).map(JSON.parse),
      );
      const trace = randomUUID().replaceAll("-", "");
      const parent = "00f067aa0ba902b7";
      const id = await host.create({
        headers: { traceparent: `00-${trace}-${parent}-01` },
      });
      await host.edit(id, "Private");
      const spans = () =>
        traces()
          .flatMap(({ resourceSpans }) => resourceSpans)
          .flatMap(({ scopeSpans }) => scopeSpans)
          .flatMap(({ spans }) => spans);
      const found = () => spans().find((span) => span.parentSpanId === parent);
      await until("the span of the request", found);
      assert.equal(found().traceId, trace);
      assert.equal(found().name, "POST switchboard");
      const all = () =>
        values()
          .flatMap(({ resourceMetrics }) => resourceMetrics)
          .flatMap(({ scopeMetrics }) => scopeMetrics)
          .flatMap(({ metrics }) => metrics);
      const total = (name) =>
        all()
          .filter((metric) => metric.name === name)
          .flatMap(({ sum }) => sum.dataPoints)
          .reduce((sum, { asInt }) => sum + Number(asInt), 0);
      // The sum of all exports, because each has only what is new.
      await until("the jobs", () => total("reactor.queue.jobs.enqueued") > 1);
      const size = all().find(
        ({ name }) => name === "powerhouse_database_size_bytes",
      );
      assert(size.gauge.dataPoints[0].asDouble > 10_000);

      // It sleeps with all of this turned on, and then sends nothing.
      await quiet(host);
      const before = service.got.length;
      await sleep(host);
      assert.equal(service.got.length, before);

      const events = () => service.bodies("errors.test/api/7/envelope/");
      assert.deepEqual(events(), []);
      await (await host.fetch("/test/panic")).text();
      assert.equal(await host.text("/health"), "OK");
      // The next panic could come at once, so the start sends it first.
      assert.equal(events().length, 1);
      const event = JSON.parse(events()[0].split("\n")[2]);
      assert.equal(event.message, "The server panicked");
      assert.match(event.tags.place, /server\.rs:\d+$/);
      assert.equal(event.environment, "test");
      const after = service.got.length;

      // The next start does not know about it any more.
      await host.restart();
      assert.equal(await host.text("/health"), "OK");
      await until("the last export", () => service.got.length > after);
      assert.equal(events().length, 1, "the event came twice");
      for (const { body } of service.got)
        for (const secret of ["Private", "a test ends", id])
          assert(!body.includes(secret), body);
      return `${before} requests to the services`;
    } finally {
      service.close();
    }
  },
  { SENTRY_DSN: "http://key@errors.test/7", SENTRY_ENV: "test" },
);

const full = check(
  "A database that is nearly full",
  OPEN,
  async (host) => {
    const answer = await host.fetch("/ready");
    assert.equal(answer.status, 200);
    assert.match(await answer.text(), /the database has 7\.0 GB.* 10 GB/);
    // The one document that is here can still change.
    const id = await host.create();
    host.secrets.TEST_SIZE = "9500000000";
    host.files = false;
    await host.restart();
    const notice = await host.text("/ready");
    assert.match(notice, /takes no new documents.*PH_ATTACHMENTS/);
    await until("the warning", () => host.count(/PH_ATTACHMENTS, so all old/));
    const refused = await host.create().catch((error) => error);
    assert.match(String(refused?.message), /StoreFullError/);
    await host.edit(id, "Still here");
    assert.equal((await host.read(id)).name, "Still here");
    host.files = true;
    host.secrets.TEST_SIZE = "6900000000";
    await host.restart();
    assert.equal(await host.text("/ready"), "OK");
  },
  { TEST_SIZE: "7000000000" },
);

await Promise.all([lines, counters, sent, full]);
finish();
