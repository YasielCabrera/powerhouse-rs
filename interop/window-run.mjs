// Run one acceptance window. It prints what a user would see in the system
// browser and in a save dialog, so a test opens neither of them. A window that
// `onEvent` stops from outside gives no report.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

export async function runWindow(
  program,
  args,
  {
    onEvent = () => undefined,
    timeout = 100000,
    input = "ignore",
    stopped = false,
    ...options
  } = {},
) {
  const child = spawn(program, args, {
    ...options,
    stdio: [input, "pipe", "pipe"],
  });
  const closed = new Promise((done, fail) => {
    child.once("error", fail);
    child.once("close", (code, signal) => done(code ?? signal));
  });
  let stderr = "";
  child.stderr.on("data", (chunk) => (stderr += chunk));
  const timer = setTimeout(() => child.kill("SIGKILL"), timeout);
  const events = [];
  let report;
  try {
    for await (const line of createInterface({ input: child.stdout })) {
      const value = JSON.parse(line);
      if ("ready" in value) report = value;
      else {
        events.push(value);
        await onEvent(value, child);
      }
    }
    const status = await closed;
    if (status !== 0 || !report !== stopped)
      throw Error(
        `the window stopped with ${status}: ${stderr}\n${JSON.stringify(events)}`,
      );
    return { report, events, stderr };
  } finally {
    clearTimeout(timer);
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await closed.catch(() => undefined);
    }
  }
}

/** Name the kind and the value of each event, in the order of the window. */
export const list = (events, kind) =>
  events.filter((event) => kind in event).map((event) => event[kind]);

/**
 * The name that the page gave to a saved file. The WebKitGTK of Ubuntu 26.04
 * suggests it with `_` for each space.
 */
export const plain = (name) =>
  process.platform === "linux" ? name.replaceAll("_", " ") : name;

// Everything below runs in the page of the window.
function tools() {
  const events = [];
  addEventListener("ph-probe", (event) => events.push(event.detail));
  const pause = (ms) => new Promise((done) => setTimeout(done, ms));
  const until = async (find, what, ms = 20000) => {
    const end = Date.now() + ms;
    for (;;) {
      const found = await find();
      if (found) return found;
      if (Date.now() > end)
        throw new Error(
          `Missing ${what} in ${JSON.stringify(events)}\n${document.body.innerText.slice(-400)}`,
        );
      await pause(50);
    }
  };
  const count = (kind) => events.filter((event) => kind in event).length;
  const name = (node) => node.getAttribute("aria-label") ?? node.textContent;
  /** Wait for the innermost visible node with this label or text. */
  const find = (selector, text) =>
    until(
      () =>
        [...document.querySelectorAll(selector)].findLast(
          (node) => node.offsetParent && name(node).trim() === text,
        ),
      selector + " " + text,
    );
  const click = async (selector, text) => (await find(selector, text)).click();
  const fill = async (selector, text) => {
    const node = await until(
      () => document.querySelector(selector),
      "field " + selector,
    );
    const { set } = Object.getOwnPropertyDescriptor(
      HTMLInputElement.prototype,
      "value",
    );
    set.call(node, text);
    node.dispatchEvent(new Event("input", { bubbles: true }));
    // Let the page take the value over.
    await pause(200);
    return node;
  };
  const enter = async (selector, text) => {
    const node = await fill(selector, text);
    node.dispatchEvent(
      new KeyboardEvent("keyup", { key: "Enter", bubbles: true }),
    );
  };
  return { events, pause, until, count, find, click, fill, enter };
}
/** The text of a probe script that runs `action` with the tools above. */
export const script = (action, ...args) =>
  `return (${action})((${tools})(), ...${JSON.stringify(args)})`;
