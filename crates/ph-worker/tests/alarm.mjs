// The alarm does all work without a request: jobs that a kill cut off, steps
// with a pause, and edits whose request was slow to arrive.
//   node crates/ph-worker/tests/alarm.mjs
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, request } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import {
  check,
  clock,
  finish,
  LATER,
  OPEN,
  rename,
  renown,
  until,
} from "./harness.mjs";

/** Waits for the alarm without a request, and until its work is done. */
const alarm = (host, more = 1) => {
  const before = host.count("alarm ended");
  return until("the end of an alarm", () => {
    return host.count("alarm ended") >= before + more;
  });
};

const jobs = check(
  "Jobs end without a request after 10 kills inside the alarm",
  OPEN,
  async (host) => {
    // The alarm that follows a kill need not take ten seconds.
    host.secrets.TEST_ALARM = "500";
    host.secrets.TEST_DUTIES = "slow";
    await host.restart();
    const ids = [];
    for (let n = 0; n < 20; n++) ids.push(await host.create());
    const accepted = [];
    /** Sends jobs, and ends the server while it works on them. */
    const load = async (round) => {
      let answers = 0;
      const enough = Promise.withResolvers();
      const sending = Array.from({ length: 60 }, async (_, n) => {
        const names = Array.from({ length: 5 }, (_, i) => `${round}-${n}-${i}`);
        const [id, actions] = [ids[n % ids.length], names.flatMap(rename)];
        await host.query(LATER, { id, actions });
        accepted.push(...names);
        // The kill comes directly with an early answer. After more of them, or
        // after a pause, a quick server has already done all the jobs.
        if (++answers === 5) enough.resolve();
      });
      const sent = Promise.allSettled(sending);
      await Promise.race([enough.promise, sent]);
      await host.server.stop();
      await sent;
    };
    // The server can be quicker than the kill.
    for (let round = 0; round < 10; round++) {
      await load(round);
      if (host.waiting().length) break;
      await host.start();
    }
    const left = [];
    for (let kill = 0; kill < 10; kill++) {
      left.push(host.waiting().length);
      await host.start();
      // The alarm opens the object, which begins with the jobs. Each time the
      // end comes at another place.
      const line = kill % 2 ? "alarm began" : "start";
      await until(line, () => host.count(line));
      await delay(kill * 10);
      assert.equal(host.count("alarm ended"), 0, "the alarm was too quick");
      await host.server.stop();
    }
    assert(left[0], "all jobs ended before each kill");
    delete host.secrets.TEST_DUTIES;
    await host.start();
    await alarm(host);
    await host.server.stop();
    assert.deepEqual(host.waiting(), []);
    await host.start();
    const names = (await Promise.all(ids.map((id) => host.names(id)))).flat();
    assert.equal(new Set(names).size, names.length, "an edit is there twice");
    const lost = accepted.filter((name) => !names.includes(name));
    assert.deepEqual(lost, []);
    return `${accepted.length} accepted edits, 0 lost, 0 repeated, documents with jobs at the kills: ${left}`;
  },
);

const steps = [false, true].map((kill) =>
  check(
    `A step with a pause ends without a request${kill ? " after a kill" : ""}`,
    OPEN,
    async (host) => {
      host.secrets.TEST_DUTIES = "step broken often";
      await host.restart();
      await host.create();
      const started = performance.now();
      await until("the step", () => host.count("step began"));
      if (kill) {
        await until("a pause", () => host.count("often ran") > 1);
        await host.restart();
      }
      await until("the end of the step", () => host.count("step ended"));
      const time = performance.now() - started;
      assert(time > 4500, `it ended after ${time} ms`);
      // A kill in the middle of an alarm moves everything to the next one, and
      // then the step can end first.
      if (kill)
        await until("the other duty", () => host.count("often ran") >= 3);
      // One that always fails holds up nobody, and does not run all the time.
      const [often, broken] = ["often ran", "broken ran"].map((line) =>
        host.count(line),
      );
      assert(often >= 3, `the other duty ran ${often} times`);
      assert(broken <= 2, `the broken duty ran ${broken} times`);
      return `after ${Math.round(time)} ms`;
    },
  ),
);

const idle = check("An idle object sleeps", OPEN, async (host) => {
  await host.edit(await host.create(), "One");
  await host.fetch("/ready");
  const rests = async () => {
    const { alarm, timers } = await host.usage();
    return timers === 0 && (alarm === null || alarm >= Date.now() + 60_000);
  };
  await until("a late alarm", rests);
  const { alarm } = await host.usage();
  return alarm ? `for ${Math.round((alarm - Date.now()) / 1000)} s` : "";
});

/** Longer than an alarm that comes from the start of the request. */
const SLOW = 6_000;
/** Sends the end of this body late. It gives back the status of the answer,
 * and what `before` said before the end left. */
async function slowly(host, path, body, before) {
  const sent = request(host.server.url + path, {
    method: "POST",
    headers: { "content-type": "application/json" },
  });
  const signal = AbortSignal.timeout(60_000);
  const answered = once(sent, "response", { signal });
  sent.write(body.slice(0, 5));
  await delay(SLOW);
  const seen = before();
  sent.end(body.slice(5));
  const [answer] = await answered;
  await answer.toArray();
  return [answer.statusCode, seen];
}
const mutation = check("An edit with a slow body", OPEN, async (host) => {
  const id = await host.create();
  const variables = { id, actions: rename("Slow") };
  const body = JSON.stringify({ query: LATER, variables });
  const before = () => host.count("alarm set");
  const [status, alarms] = await slowly(host, "/graphql", body, before);
  assert.equal(status, 200);
  assert(before() > alarms, "the commit set no alarm");
  await until("the edit", async () => (await host.names(id)).length);
  assert.deepEqual(await host.names(id), ["Slow"]);
});

/** The body of the webhook is slow, and the server ends while the run waits. */
const hook = renown(async (url, address, authorization) => {
  const core = { pieceName: "@powerhousedao/piece-core", pieceVersion: "1" };
  const pause = { id: "pause", key: "pause", ...core, actionName: "delay" };
  const definition = {
    trigger: {
      ...{ id: "start", ...core, triggerName: "webhook" },
      config: { scheme: "none" },
    },
    steps: [{ ...pause, config: { amount: 5, unit: "seconds" } }],
    edges: [{ id: "1", from: "start", to: "pause", port: "next" }],
  };
  const settings = {
    ...OPEN,
    node: { ...OPEN.node, renown: { source: "rest", url } },
    authorization: { policy: "ADMIN_ONLY", admins: [address] },
    workflows: [{ id: "hook", definition }],
  };
  const secrets = { PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64) };
  const run = async (host) => {
    host.headers = { authorization };
    const query = (field) => host.query(`{ workflowRuntime { ${field} } }`);
    const { workflowRuntime } = await query(
      `webhookEndpoint(workflowId: "hook") { url }`,
    );
    // The link has the public address, and this test asks the server directly.
    const path = new URL(workflowRuntime.webhookEndpoint.url).pathname;
    const before = () => host.count("alarm set");
    const [status, alarms] = await slowly(host, path, '{"a":1}', before);
    assert.equal(status, 202);
    assert(before() > alarms, "the webhook set no alarm");
    // A run that is not at rest belongs to the old server for a minute.
    await until("the pause of the run", () => host.count("run waits"));
    await host.restart();
    await until("the end of the run", () => host.count("run ended"));
    const { runs } = (await query("runs { status startedAt endedAt }"))
      .workflowRuntime;
    assert.deepEqual(
      runs.map((run) => run.status),
      ["SUCCEEDED"],
    );
  };
  const name = "A workflow with a pause after a webhook with a slow body";
  await check(name, settings, run, secrets);
});

/** A peer whose requests reach the server slowly. */
async function behind(target, before, run) {
  const seen = [];
  const server = createServer(
    { keepAliveTimeout: 0 },
    async (asked, answer) => {
      const body = Buffer.concat(await asked.toArray());
      const push = body.includes("pushSyncEnvelopes");
      const sent = request(target() + asked.url, {
        method: asked.method,
        headers: { ...asked.headers, host: new URL(target()).host },
      });
      sent.on("error", () => answer.destroy());
      sent.on("response", (got) => {
        if (push) seen.push(got.statusCode);
        answer.writeHead(got.statusCode, got.headers);
        got.pipe(answer);
      });
      sent.write(body.subarray(0, body.length / 2));
      if (push) await delay(SLOW);
      if (push) before();
      sent.end(body.subarray(body.length / 2));
    },
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    await run(`http://127.0.0.1:${server.address().port}`, seen);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}
const push = check("A push with a slow body", OPEN, async (office) => {
  const parent = await office.drive();
  const id = await office.create({ parent });
  let alarms;
  await behind(
    () => office.server.url,
    () => (alarms = office.count("alarm set")),
    async (proxy, seen) => {
      const url = `${proxy}/graphql/r`;
      const settings = {
        ...OPEN,
        peers: [{ id: "office", url, drive: parent, intervalMs: 200 }],
      };
      await check("The Worker that pushes", settings, async (home) => {
        // Nobody sends a request to it until it has the document.
        const has = () => home.read(id).catch(() => undefined);
        await until("the document", has);
        const pushes = seen.length;
        await home.edit(id, "From home");
        await until("the push", () => seen.length > pushes);
        await home.server.stop();
      });
      assert(seen.every((status) => status === 200));
      assert(office.count("alarm set") > alarms, "the push set no alarm");
      await until("the edit", async () => (await office.names(id)).length);
      assert.deepEqual(await office.names(id), ["From home"]);
    },
  );
});

const follower = check("A Worker that others follow", OPEN, async (office) => {
  // The link of a drive has the address of its server.
  await office.publish();
  const parent = await office.drive();
  const id = await office.create({ parent });
  const remote = { url: `${office.url}/d/${parent}` };
  const node = { ...OPEN.node, drives: [{ slug: "office", remote }] };
  await office.stop();
  const FASTER = 10;
  const run = async (home) => {
    // The other server is away, and this one works nevertheless.
    await home.edit(await home.create(), "Alone");
    const failed = "the drive office waits for its server";
    await until("a try", () => home.server.log().includes(failed));
    await office.start();
    await until("the drive", () => home.read(id).catch(() => undefined));
    await office.edit(id, "From the office");
    const has = (host, name) => async () =>
      (await host.names(id)).includes(name);
    await until("the edit of the office", has(home, "From the office"));

    // The pause grows, although the object starts again in between.
    const rests = async (when) => {
      await until(`a long pause ${when}`, async () => {
        const { alarm } = await home.usage();
        return alarm >= Date.now() + 20_000 / FASTER;
      });
      // The timer of the last counters does not follow the fast clock, so it
      // can take most of the pause.
      const awake = async () => (await home.usage()).timers;
      await until(
        `the end of all timers ${when}`,
        async () => !(await awake()),
      );
    };
    await rests("at first");
    await home.restart();
    await rests("after a start");
    const before = await home.usage();
    // The object also sleeps soon after an edit for nobody else.
    await home.edit(await home.create(), "Alone");
    await rests("after an edit");

    const after = await home.usage();
    assert.equal(after.number, before.number, "the object ended");

    // Many edits in a row share the exchanges, here in the time of a clock.
    Object.assign(home.secrets, clock(1, 3_600_000));
    await home.restart();
    await home.edit(id, "Now");
    await until("an edit", has(office, "Now"));
    const { alarms } = await home.usage();
    const names = Array.from({ length: 30 }, (_, n) => `Edit ${n}`);
    for (const name of names) await home.edit(id, name);
    await until("the last edit", has(office, names.at(-1)));
    const changes = (await home.usage()).alarms - alarms;
    assert(changes < names.length, `${changes} changes of the alarm`);
    return `${changes} changes of the alarm for ${names.length} edits`;
  };
  const secrets = clock(FASTER);
  await check("A Worker follows another one", { ...OPEN, node }, run, secrets);
});

const refused = check(
  "Work waits for a server that starts",
  OPEN,
  async (host) => {
    host.secrets.TEST_DUTIES = "step";
    await host.restart();
    await host.create();
    await until("the step", () => host.count("step began"));
    const key = host.secrets.PH_RENOWN_PRIVATE_KEY;
    host.secrets.PH_RENOWN_PRIVATE_KEY = "broken";
    await host.restart();
    const failed = () => host.count(/^The server did not start: /);
    await until("two starts", () => failed() > 1);
    host.secrets.PH_RENOWN_PRIVATE_KEY = key;
    await host.restart();
    await until("the end of the step", () => host.count("step ended"));
  },
);

await Promise.all([
  refused,
  jobs,
  ...steps,
  idle,
  mutation,
  hook,
  push,
  follower,
]);
finish();
