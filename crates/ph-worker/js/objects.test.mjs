// What the Worker in front asks the objects, with a false platform. workerd
// answers too fast to have many questions open at once.
import assert from "node:assert/strict";
import { mock, test } from "node:test";

const HOME = 0;
let isolates = 0;
/** A new isolate, and two objects with these drives. */
async function isolate() {
  const drives = [new Set(["near"]), new Set(["far"])];
  const state = { drives, asked: 0, open: 0, most: 0, wait: undefined };
  const objects = {
    get: (id) => ({
      async ask(question) {
        state.asked++;
        state.most = Math.max(state.most, ++state.open);
        await state.wait;
        state.open--;
        const { of } = JSON.parse(question);
        const documents = of.documents.filter((name) => drives[id].has(name));
        return JSON.stringify({ documents });
      },
    }),
  };
  const front = await import(`./objects.mjs?${++isolates}`);
  const route = (name, path = "/graphql") => {
    const url = new URL(`https://docs.test${path}`);
    const headers = new Headers(name && { "drive-id": name });
    return front.route(new Request(url), url, headers, objects, [0, 1]);
  };
  const isMoved = (place, status) =>
    front.isMoved(place, status, objects, [0, 1]);
  return { ...front, route, isMoved, state };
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
    const { errors } = await answer.json();
    assert.equal(errors[0].extensions.code, "SERVER_BUSY");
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

test("a wrong name that comes again asks nobody, until it can be right", async () => {
  mock.timers.enable({ apis: ["Date"] });
  try {
    const { isMade, route, isMoved, state } = await isolate();
    const place = await route("new");
    assert.equal(state.asked, 2);
    for (let n = 0; n < 10; n++) await isMoved(await route("new"), 421);
    assert.equal(state.asked, 2);

    // This isolate gives the request that makes the drive to its object.
    state.drives[1].add("new");
    isMade(place, "POST", 200);
    assert.deepEqual(await route("new"), { to: 1, name: "new" });

    // Another one hears nothing of it.
    await route("later");
    state.drives[0].add("later");
    assert.equal((await route("later")).absent, true);
    mock.timers.tick(3000);
    assert.deepEqual(await route("later"), { to: 0, name: "later" });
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
