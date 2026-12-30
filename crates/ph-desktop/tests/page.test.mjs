import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

const script = readFileSync(new URL("../js/page.js", import.meta.url), "utf8");
const MAC = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)";
const WINDOWS = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)";

/** The window of a page, with the two phases of an event. */
function open(userAgent) {
  const posts = [];
  const listeners = [];
  const same = (type, act, capture) => (item) =>
    item.type === type && item.act === act && item.capture === capture;
  const window = {
    navigator: { userAgent },
    ipc: { postMessage: (text) => posts.push(JSON.parse(text)) },
    addEventListener(type, act, capture = false) {
      if (!listeners.some(same(type, act, capture)))
        listeners.push({ type, act, capture });
    },
    removeEventListener(type, act, capture = false) {
      const at = listeners.findIndex(same(type, act, capture));
      if (at >= 0) listeners.splice(at, 1);
    },
  };
  new Function("window", script)(window);
  assert.deepEqual(posts.splice(0), [{ type: "boot" }]);
  /** Send an event to a target, and return what the page posts. */
  function send(type, init, { target = element(), editor } = {}) {
    const event = {
      type,
      defaultPrevented: false,
      preventDefault() {
        this.defaultPrevented = true;
      },
      composedPath: () => [target, {}, window],
      ...init,
    };
    const phase = (capture) =>
      listeners
        .filter((item) => item.type === type && item.capture === capture)
        .forEach((item) => item.act(event));
    phase(true);
    editor?.(event);
    phase(false);
    return { posts: posts.splice(0), prevented: event.defaultPrevented };
  }
  return { window, send };
}
/** An element that matches one of the selectors in a list. */
function element(selector, isContentEditable = false) {
  return {
    isContentEditable,
    matches: (list) => list.split(", ").includes(selector),
  };
}
const none = { metaKey: false, ctrlKey: false, altKey: false, shiftKey: false };
const key = (letter, modifiers) => ({
  ...none,
  key: letter,
  code: "Key" + letter.toUpperCase(),
  ...modifiers,
});
const ask = (redo) => ({
  posts: [{ type: "host", request: { keys: { redo } } }],
  prevented: true,
});
const NOTHING = { posts: [], prevented: false };
const KEPT = { posts: [], prevented: true };

test("the keys of each system undo and redo", () => {
  const mac = open(MAC);
  const meta = { metaKey: true };
  assert.deepEqual(mac.send("keydown", key("z", meta)), ask(false));
  assert.deepEqual(
    mac.send("keydown", key("Z", { ...meta, shiftKey: true })),
    ask(true),
  );
  assert.deepEqual(mac.send("keydown", key("y", meta)), NOTHING);
  assert.deepEqual(mac.send("keydown", key("z", { ctrlKey: true })), NOTHING);

  const other = open(WINDOWS);
  const ctrl = { ctrlKey: true };
  assert.deepEqual(other.send("keydown", key("z", ctrl)), ask(false));
  assert.deepEqual(other.send("keydown", key("y", ctrl)), ask(true));
  assert.deepEqual(
    other.send("keydown", key("Z", { ...ctrl, shiftKey: true })),
    ask(true),
  );
  const cyrillic = { ...none, key: "я", code: "KeyZ", ...ctrl };
  assert.deepEqual(other.send("keydown", cyrillic), ask(false));
  // On a French keyboard, W has the place of Z.
  const french = { ...none, key: "w", code: "KeyZ", ...ctrl };
  assert.deepEqual(other.send("keydown", french), NOTHING);
  const dvorak = { ...none, key: ";", code: "KeyZ", ...ctrl };
  assert.deepEqual(other.send("keydown", dvorak), NOTHING);
  for (const modifiers of [{}, { metaKey: true }, { ...ctrl, altKey: true }])
    assert.deepEqual(other.send("keydown", key("z", modifiers)), NOTHING);
  // The browser sends one without a key when it fills in a form.
  assert.deepEqual(other.send("keydown", { ...none, ...ctrl }), NOTHING);
});

test("a field and an editor keep their keys", () => {
  const page = open(WINDOWS);
  const undo = key("z", { ctrlKey: true });
  const fields = ["input", "textarea", "select"].map((name) => element(name));
  for (const target of [...fields, element("div", true)])
    assert.deepEqual(page.send("keydown", undo, { target }), NOTHING);
  const editor = (event) => event.preventDefault();
  assert.deepEqual(page.send("keydown", undo, { editor }), KEPT);
  assert.deepEqual(page.send("keydown", undo), ask(false));
  // A package can listen on the window, long after this script.
  page.window.addEventListener("keydown", editor);
  assert.deepEqual(page.send("keydown", undo), KEPT);
});

test("a package gets everything from the parts that changed", () => {
  const { window } = open(MAC);
  const packets = [];
  window.powerhouse = { render: (packet) => packets.push(packet) };
  const next = (parts) => {
    window.powerhouseParts(parts);
    return packets.at(-1);
  };
  const file = (id) => ({ id, kind: "file" });
  const document = { state: 1 };
  const alone = next({ document, models: ["model"] });
  assert.deepEqual(alone, { document, models: ["model"] });
  const first = next({
    drive: { name: "Studio" },
    nodes: [
      file("b"),
      { id: "folder", kind: "folder" },
      file("open"),
      file("a"),
    ],
    driveDocuments: { a: { goal: "A" }, b: { goal: "B" } },
  });
  // In the order of the nodes, and without the open one.
  assert.deepEqual(first.driveDocuments, [{ goal: "B" }, { goal: "A" }]);
  assert.equal(first.document, document);

  const second = next({ driveDocuments: { a: { goal: "New" } } });
  assert.deepEqual(second.driveDocuments, [{ goal: "B" }, { goal: "New" }]);
  // React sees by the identity what is the same.
  assert.equal(second.models, first.models);
  assert.equal(second.driveDocuments[0], first.driveDocuments[0]);
  assert.equal(next({ document }).driveDocuments, second.driveDocuments);

  const third = next({
    nodes: [file("open"), file("a")],
    driveDocuments: { b: null },
  });
  assert.deepEqual(third.driveDocuments, [{ goal: "New" }]);
  const last = next({
    drive: null,
    nodes: null,
    driveDocuments: { a: null },
  });
  assert.deepEqual(last, { document, models: ["model"] });
});
