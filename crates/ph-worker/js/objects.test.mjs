// What the Worker in front asks the objects, with a false platform. workerd
// answers too fast to have many questions open at once.
import assert from "node:assert/strict";
import { mock, test } from "node:test";

const HOME = 0;
let isolates = 0;
/** A new isolate, and two objects with these drives. */
async function isolate() {
  const drives = [new Set(["near"]), new Set(["far"])];
  const state = { drives, asked: 0, open: 0, wait: undefined, waits: {} };
  const objects = {
    get: (id) => ({
      async ask(question) {
        state.asked++;
        state.open++;
        try {
          await (state.waits[id] ?? state.wait);
        } finally {
          state.open--;
        }
        const { of } = JSON.parse(question);
        const documents = of.documents.filter((name) => drives[id].has(name));
        return JSON.stringify({ documents });
      },
    }),
  };
  const front = await import(`./objects.mjs?${++isolates}`);
  const route = (name, path = "/graphql", client) => {
    const url = new URL(`https://docs.test${path}`);
    const headers = new Headers(name && { "drive-id": name });
    if (client) headers.set("cf-connecting-ip", client);
    return front.route(new Request(url), url, headers, objects, [0, 1]);
  };
  const isMoved = (place, status) =>
    front.isMoved(place, status, objects, [0, 1]);
  return { ...front, route, isMoved, state };
}
const code = async (answer) => (await answer.json()).errors[0].extensions.code;
/** The time goes on, and all that waits for it runs. */
async function pass(ms) {
  for (let gone = 0; gone < ms; gone += 10) {
    mock.timers.tick(10);
    await new Promise(setImmediate);
  }
}
async function withClock(run) {
  mock.timers.enable({ apis: ["Date", "setTimeout", "setInterval"] });
  try {
    await run();
  } finally {
    mock.timers.reset();
  }
}

test("invented names leave room for the drives that the isolate knows", async () => {
  const { route, isMoved, state } = await isolate();
  assert.equal((await route("far")).to, 1);
  let go;
  state.wait = new Promise((resolve) => (go = resolve));
  const invented = Array.from({ length: 1000 }, (_, n) =>
    [
      () => route(`invented-${n}`),
      () => route(undefined, `/d/invented-${n}`),
      () => route(undefined, `/attachments/hash?documentId=invented-${n}`),
    ][n % 3](),
  );
  const known = await route("far");
  assert.equal(known.to, 1);
  // A question about it does not wait for the others, up to a limit of its own.
  const checks = Array.from({ length: 101 }, () => isMoved(known, 404));
  assert.equal((await checks.pop()).status, 503);
  assert.equal(state.open, 400);
  go();
  assert.deepEqual(await Promise.all(checks), Array(100).fill(undefined));
  assert.equal((await route("far")).to, 1);
  const answers = await Promise.all(invented);
  const refused = answers.filter((answer) => answer instanceof Response);
  assert.equal(refused.length, 900);
  for (const answer of refused) {
    assert.equal(answer.status, 503);
    assert.equal(answer.headers.get("retry-after"), "1");
    assert.equal(await code(answer), "SERVER_BUSY");
  }
  // Now there is room again.
  assert.equal((await route("near")).to, 0);
});

test("many clients of one drive cause one question", async () => {
  const { route, state } = await isolate();
  let go;
  state.wait = new Promise((resolve) => (go = resolve));
  const clients = Array.from({ length: 150 }, () => route("far"));
  assert.equal(state.asked, 2);
  go();
  for (const place of await Promise.all(clients)) assert.equal(place.to, 1);
  assert.equal(state.asked, 2);
});

test("those who wait for a question get its answer, also a refusal", () =>
  withClock(async () => {
    const { route, state } = await isolate();
    let fail;
    state.waits[1] = new Promise((_, reject) => (fail = reject));
    const clients = Array.from({ length: 50 }, () => route("absent"));
    // Longer than a request without life would count.
    await pass(3000);
    fail(Error("the object is away"));
    await pass(20);
    for (const answer of await Promise.all(clients)) {
      assert.equal(answer.status, 503);
      assert.equal(await code(answer), "OBJECT_UNAVAILABLE");
    }
    assert.equal(state.asked, 2);
  }));

test("nobody gets the answer of a time before the drive was made", () =>
  withClock(async () => {
    const { isMade, route, state } = await isolate();
    let go;
    state.wait = new Promise((resolve) => (go = resolve));
    const before = [route("new"), route("new")];
    isMade("POST", 200);
    const after = route("new");
    // The objects answer that nobody has it.
    go();
    await new Promise(setImmediate);
    state.drives[1].add("new");
    await pass(40);
    for (const place of await Promise.all(before))
      assert.equal(place.absent, true);
    assert.equal((await after).to, 1);
  }));

test("a silent object holds up only what it can have", () =>
  withClock(async () => {
    const { route, state } = await isolate();
    state.waits[0] = new Promise(() => {});
    assert.equal((await route("far")).to, 1);
    const absent = route("absent");
    await pass(10_000);
    assert.equal(await code(await absent), "OBJECT_UNAVAILABLE");
  }));

test("one client leaves room for the others", async () => {
  const { route, state } = await isolate();
  let go;
  state.wait = new Promise((resolve) => (go = resolve));
  const [one, other] = ["192.0.2.1", "192.0.2.2"];
  const ask = (n) => route(`invented-${n}`, undefined, one);
  const invented = Array.from({ length: 26 }, (_, n) => ask(n));
  assert.equal(await code(await invented.pop()), "SERVER_BUSY");
  const far = route("far", undefined, other);
  go();
  assert.equal((await far).to, 1);
  for (const place of await Promise.all(invented))
    assert.equal(place.absent, true);
});

test("a request that the platform ended keeps no place and no name", () =>
  withClock(async () => {
    const { route, state } = await isolate();
    const { setInterval } = globalThis;
    globalThis.setInterval = () => {};
    state.wait = new Promise(() => {});
    for (let n = 0; n < 100; n++) void route(n ? `invented-${n}` : "far");
    globalThis.setInterval = setInterval;
    state.wait = undefined;
    assert.equal(await code(await route("near")), "SERVER_BUSY");
    const far = route("far");
    await pass(1000);
    assert.equal((await far).to, 1);
    assert.equal((await route("near")).to, 0);
  }));

test("a wrong name that comes again asks nobody, until it can be right", async () => {
  mock.timers.enable({ apis: ["Date"] });
  try {
    const { isMade, route, isMoved, state } = await isolate();
    await route("new");
    assert.equal(state.asked, 2);
    for (let n = 0; n < 10; n++) await isMoved(await route("new"), 421);
    assert.equal(state.asked, 2);

    // This isolate gives the request that makes the drive to its object.
    state.drives[1].add("new");
    isMade("POST", 200);
    assert.equal((await route("new")).to, 1);

    // Another one hears nothing of it.
    await route("later");
    state.drives[0].add("later");
    assert.equal((await route("later")).absent, true);
    mock.timers.tick(3000);
    const later = await route("later");
    assert.deepEqual([later.to, later.name], [0, "later"]);
  } finally {
    mock.timers.reset();
  }
});

test("a name that no document can have asks nobody", async () => {
  const { route, state } = await isolate();
  for (const name of [" ", "x".repeat(513), "%00", "a%0Ab"]) {
    const place = await route(undefined, `/d/${name}`);
    assert.deepEqual(place, { to: HOME });
  }
  assert.equal(state.asked, 0);
});

test("a drive that moved gets another place", async () => {
  const { route, isMoved, state } = await isolate();
  const place = await route("near");
  state.drives[0].delete("near");
  state.drives[1].add("near");
  assert.equal((await isMoved(place, 421)).status, 503);
  assert.equal((await route("near")).to, 1);
});
