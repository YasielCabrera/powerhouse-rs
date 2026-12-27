// Workflows without a request, over kills and sleeps, and requests that wait
// for a run.
//   node crates/ph-worker/tests/workflows.mjs
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { check, finish, OPEN, renown, until } from "./harness.mjs";

const count = (host, line) => host.server.log().split(`${line}\n`).length - 1;
const core = { pieceName: "@powerhousedao/piece-core", pieceVersion: "1" };
const step = (id, actionName, config) => ({
  ...{ id, key: id, ...core, actionName, config },
});
/** A workflow whose steps run one after the other. */
const flow = (id, triggerName, config, ...steps) => {
  const all = ["start", ...steps.map(({ id }) => id)];
  const edges = steps.map(({ id: to }, n) => {
    return { id: `${n}`, from: all[n], to, port: "next" };
  });
  const trigger = { id: "start", ...core, triggerName, config };
  return { id, definition: { trigger, steps, edges } };
};
/** From now on, the clock of the program runs with this factor. */
const clock = (factor, ahead = 0) => ({
  TEST_CLOCK: `${Date.now()} ${Date.now() + ahead} ${factor}`,
});
/** The runs on the disk, the oldest one first. The server must not run. */
const runs = (host) =>
  host
    .rows("workflow.runs")
    .map(({ payload }) => JSON.parse(payload).run)
    .sort((a, b) => a.firedAt - b.firedAt);

/** A server with these workflows, whose clock has this factor. */
const signedIn = (name, workflows, run, factor = 1) =>
  renown((url, address, authorization) => {
    const settings = {
      ...OPEN,
      node: { ...OPEN.node, renown: { source: "rest", url } },
      authorization: { policy: "ADMIN_ONLY", admins: [address] },
      workflows,
    };
    const secrets = {
      PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64),
      ...clock(factor),
    };
    const post = (host, path, body) =>
      host.fetch(path, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
    const body = async (host) => {
      host.headers = { authorization };
      const [{ id, definition }] = workflows;
      if (definition.trigger.triggerName !== "webhook") return run(host);
      const { workflowRuntime } = await host.query(
        `query ($id: String!) { workflowRuntime {
          webhookEndpoint(workflowId: $id) { url }
        } }`,
        { id },
      );
      const { pathname } = new URL(workflowRuntime.webhookEndpoint.url);
      return run(host, (body) => post(host, pathname, body));
    };
    return check(name, settings, body, secrets);
  });

const schedule = signedIn(
  "A schedule runs while no request comes",
  [
    flow(
      "tick",
      "schedule",
      { mode: "interval", every: 1, unit: "minutes" },
      step("check", "assert", { value: "yes" }),
    ),
  ],
  async (host) => {
    // The platform makes the object for the first request.
    await host.fetch("/ready");
    await until("the first run", () => count(host, "run ended"));
    await host.restart();
    await until("two more runs", () => count(host, "run ended") >= 2);
    await host.server.stop();
    const all = runs(host);
    const times = all.map(({ trigger }) => Date.parse(trigger.scheduledFor));
    const ended = all.filter(({ status }) => status === "SUCCEEDED");
    assert(ended.length >= 3);
    // The server can stop while the next one begins.
    assert(all.length - ended.length <= 1);
    for (const [n, time] of times.slice(1).entries()) {
      const minutes = (time - times[n]) / 60_000;
      assert(minutes >= 1 && minutes % 1 === 0, `${minutes} minutes`);
    }
    return `${times.length} runs`;
  },
  // A minute is three seconds.
  20,
);

const pause = signedIn(
  "A run with a delay survives five kills",
  [
    flow(
      "pause",
      "webhook",
      { scheme: "none" },
      step("before", "assert", { value: "{{trigger.payload.body.a}}" }),
      step("pause", "delay", { amount: 1, unit: "hours" }),
      step("after", "assert", { value: "{{trigger.payload.body.a}}" }),
    ),
  ],
  async (host, send) => {
    assert.equal((await send({ a: 1 })).status, 202);
    await until("the pause", () => count(host, "run waits"));
    for (let kill = 0; kill < 5; kill++) {
      // The last end comes while the run goes on. After it, a minute without
      // the old server is three seconds.
      if (kill === 4) Object.assign(host.secrets, clock(20, 3_600_000));
      await host.restart();
      const asked = host.fetch("/ready").catch(() => {});
      await until("a start", () => count(host, "start"));
      await delay(kill * 10);
      await host.server.stop();
      await asked;
    }
    // The run can end before the last kill.
    if (runs(host)[0].status !== "SUCCEEDED") {
      await host.start();
      await host.fetch("/ready");
      await until("the end of the run", () => count(host, "run ended"));
      await host.server.stop();
    }
    const [run, ...more] = runs(host);
    assert.deepEqual([run.status, more], ["SUCCEEDED", []]);
    const steps = host.rows("workflow.steps").map(({ payload }) => {
      const { key, status, attempts } = JSON.parse(payload);
      return [key, status, attempts];
    });
    assert.deepEqual(steps, [
      ["before", "SUCCEEDED", 1],
      ["pause", "SUCCEEDED", 1],
      ["after", "SUCCEEDED", 1],
    ]);
  },
);

const answer = signedIn(
  "A synchronous webhook gives the answer of its run",
  [
    flow(
      "answer",
      "webhook",
      { scheme: "none", responseMode: "sync" },
      step("stop", "stop", {
        responseType: "json",
        status: 201,
        body: { sum: "{{trigger.payload.body.a}}" },
      }),
    ),
  ],
  async (host, send) => {
    const answers = await Promise.all([1, 2, 3].map((a) => send({ a })));
    for (const [n, answer] of answers.entries()) {
      assert.equal(answer.status, 201);
      assert.deepEqual(await answer.json(), { sum: n + 1 });
    }
    assert.equal(count(host, "alarm began"), 0);
  },
  // An alarm that is due in five seconds comes after more than an hour.
  0.001,
);

const approval = signedIn(
  "The page of an approval works after a sleep",
  [
    flow(
      "ask",
      "webhook",
      { scheme: "none", responseMode: "sync" },
      step("ask", "waitForWebhook", {}),
      step("stop", "stop", {
        responseType: "json",
        body: { said: "{{steps.ask.output.queryParams.action}}" },
      }),
    ),
  ],
  async (host, send) => {
    const { resumeUrl } = await (await send({ a: 1 })).json();
    const { pathname } = new URL(resumeUrl);
    const { number } = await host.usage();
    // The platform ends an idle object after ten seconds. The computer can be
    // slow, so the page may come too early.
    let slept = false;
    for (let nap = 0; nap < 3 && !slept; nap++) {
      await delay(13_000);
      assert.match(await host.text(pathname), /action=approve/);
      slept = (await host.usage()).number > number;
    }
    assert(slept, "the object did not sleep");
    const approve = () =>
      host.json(`${pathname}/confirm?action=approve`, { method: "POST" });
    assert.equal((await approve()).status, "resumed");
    assert.equal((await approve()).status, "already");
    await until("the end of the run", () => count(host, "run ended"));
    await host.server.stop();
    const [run] = runs(host);
    assert.deepEqual(run.response.body, { said: "approve" });
  },
);

await Promise.all([schedule, pause, answer, approval]);
finish();
