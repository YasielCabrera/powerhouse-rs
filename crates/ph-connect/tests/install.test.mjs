import { test } from "node:test";
import assert from "node:assert/strict";
import { install } from "../js/install.mjs";

/** A browser that handles each registration as `attempts` say. */
function browser(t, attempts) {
  let current;
  let count = 0;
  const seen = [];
  const container = { getRegistration: async () => current };
  const value = { onLine: true, serviceWorker: container };
  const before = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  Object.defineProperty(globalThis, "navigator", { value, configurable: true });
  t.after(() => Object.defineProperty(globalThis, "navigator", before));
  t.mock.method(console, "warn", () => {});
  const register = async () => {
    const attempt = attempts[Math.min(count++, attempts.length - 1)];
    if (attempt instanceof Error) throw attempt;
    const worker = Object.assign(new EventTarget(), { state: "installing" });
    const registration = { installing: worker };
    current = registration;
    setTimeout(() => attempt(registration, () => (current = undefined)), 20);
    return registration;
  };
  return {
    value,
    seen,
    count: () => count,
    run: (pauses) => install(register, (found) => seen.push(found), pauses),
  };
}
const move = (registration, state) => {
  const { installing } = registration;
  installing.state = state;
  installing.dispatchEvent(new Event("statechange"));
};
const succeeds = (registration) => {
  registration.active = registration.installing;
  move(registration, "activated");
};
const fails = (registration, drop) => {
  move(registration, "redundant");
  registration.installing = null;
  drop();
};
// WebKit can forget a registration without an event.
const disappears = (_registration, drop) => drop();
const offline = () => new TypeError("Load failed");

test("a lost offline copy is installed again in the same visit", async (t) => {
  const page = browser(t, [disappears, succeeds]);
  await page.run([1]);
  assert.equal(page.count(), 2);
  // Connect follows each of them, because the last one has the updates.
  assert.equal(page.seen.length, 2);
  assert(page.seen.at(-1).active);
});

test("a copy that the browser has is installed once", async (t) => {
  // Its worker removes itself, as the one of a site without offline copies.
  const page = browser(t, [
    (registration, drop) => {
      succeeds(registration);
      registration.active = null;
      fails(registration, drop);
    },
  ]);
  await page.run([1, 1]);
  assert.equal(page.count(), 1);
});

test("a tab follows the copy that another tab installs", async (t) => {
  const other = { active: { state: "activated" } };
  const page = browser(t, [
    (registration) => {
      // Both happen between two looks of this tab.
      registration.installing = null;
      page.value.serviceWorker.getRegistration = async () => other;
    },
  ]);
  await page.run([1, 1]);
  assert.equal(page.count(), 1);
  assert.equal(page.seen.at(-1), other);
});

test("a tab follows another copy when its own still says that it installs", async (t) => {
  const other = { installing: Object.assign(new EventTarget(), {}) };
  const page = browser(t, [
    () => {
      // The browser dropped the first one without an event.
      page.value.serviceWorker.getRegistration = async () => other;
      setTimeout(() => succeeds(other), 1500);
    },
  ]);
  await page.run([1, 1]);
  assert.equal(page.count(), 1);
  // Connect gets it once, and checks it for new releases.
  assert.equal(page.seen.length, 2);
  assert.equal(page.seen.at(-1), other);
});

test("an installation ends although the browser gives no answer", async (t) => {
  const page = browser(t, [succeeds]);
  page.value.serviceWorker.getRegistration = () => new Promise(() => {});
  await page.run([1, 1]);
  assert.equal(page.count(), 1);
});

test("a site that forbids the offline copy is asked once", async (t) => {
  const page = browser(t, [new DOMException("no", "SecurityError")]);
  await assert.rejects(page.run([1, 1]), { name: "SecurityError" });
  assert.equal(page.count(), 1);
});

test("a copy that never arrives has an end", async (t) => {
  const page = browser(t, [offline()]);
  await assert.rejects(page.run([1, 1]), /Load failed/);
  assert.equal(page.count(), 3);
});
