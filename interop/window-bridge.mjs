// What a page in the desktop window can ask of the system: one page in the
// system browser for each click, and one save dialog for each download.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { list, plain, runWindow } from "./window-run.mjs";

const suffix = process.platform === "win32" ? ".exe" : "";
const program = resolve(
  process.env.PH_WINDOW_TEST_BIN ?? "target/debug",
  "ph-window" + suffix,
);
const root = mkdtempSync(join(tmpdir(), "ph-window-bridge-"));
const large = Buffer.alloc(3 << 20, "powerhouse");

const listen = async (handler) => {
  const server = createServer(handler).listen(0, "127.0.0.1");
  await once(server, "listening");
  return [server, "http://127.0.0.1:" + server.address().port];
};
let framed = 0;
let hidden;
const forge = `<script>
  const ask = JSON.stringify({ token: "guess", id: "1", open: "https://frame.example/" });
  for (const attempt of [
    () => top.phDesktop.openExternal("https://frame.example/"),
    () => window.phDesktop.openExternal("https://frame.example/"),
    () => window.ipc.postMessage(ask),
    () => window.webkit.messageHandlers.ipc.postMessage(ask),
    () => window.chrome.webview.postMessage(ask),
    () => window.open("https://frame.example/"),
  ]) try { attempt(); } catch {}
  parent.postMessage("tried " + location.href, "*");
</script>`;
const [other, foreign] = await listen((req, res) => {
  framed++;
  res.setHeader("content-type", "text/html").end(forge);
});
const [site, address] = await listen((req, res) => {
  if (req.url === "/frame") {
    res.setHeader("content-type", "text/html").end(forge);
  } else if (req.url === "/large.bin") {
    res
      .setHeader("content-disposition", 'attachment; filename="large.bin"')
      .end(large);
  } else if (req.url === "/hidden") {
    hidden();
    res.end();
  } else if (req.url === "/broken.bin") {
    res.writeHead(200, {
      "content-type": "application/octet-stream",
      "content-disposition": 'attachment; filename="broken.bin"',
      "content-length": large.length,
    });
    res.write(large.subarray(0, 1 << 16));
    setTimeout(() => res.destroy(), 200);
  } else {
    // Stand in for the client of Connect that the acceptance run waits for.
    res
      .setHeader("content-type", "text/html")
      .end(
        `<!doctype html><title>Bridge</title><body><script>window.ph={reactorClient:{read:{},write:{}}}</script>`,
      );
  }
});

// These functions run in the page.
const helpers = String.raw`
  const events = [];
  addEventListener("ph-probe", (event) => events.push(event.detail));
  const pause = (ms) => new Promise((done) => setTimeout(done, ms));
  const until = async (check, what) => {
    const end = Date.now() + 15000;
    while (Date.now() < end) {
      if (check()) return;
      await pause(25);
    }
    throw new Error("Missing " + what + " in " + JSON.stringify(events));
  };
  const count = (kind) => events.filter((event) => kind in event).length;
  const link = (href, change = () => {}) => {
    const node = document.createElement("a");
    node.href = href;
    node.textContent = "link";
    change(node);
    document.body.append(node);
    return node;
  };
  const download = (name, text, now = false) => {
    const url = URL.createObjectURL(new Blob([text]));
    link(url, (node) => (node.download = name)).click();
    if (now) URL.revokeObjectURL(url);
  };
`;
const run = async (
  name,
  script,
  args = [],
  { profile = "profile", ...options } = {},
) => {
  const file = join(root, name + ".js");
  writeFileSync(file, helpers + script);
  return runWindow(
    program,
    [
      "--url",
      address + "/",
      "--data-dir",
      join(root, profile),
      "--probe",
      "--probe-script",
      file,
      ...args,
    ],
    { timeout: 45000, ...options },
  );
};

try {
  const links = await run(
    "links",
    `
    // A frame can neither use the function nor forge a message. A system can
    // refuse the frame of another site, but the sandboxed page of this site
    // always runs, and there only the token stops a message.
    const tried = [];
    addEventListener("message", (event) => tried.push(event.data));
    for (const change of [
      (frame) => {
        frame.sandbox = "allow-scripts";
        frame.src = "/frame";
      },
      (frame) => (frame.src = ${JSON.stringify(foreign)}),
      (frame) => {
        frame.sandbox = "allow-scripts allow-popups";
        frame.srcdoc = ${JSON.stringify(forge).replaceAll("</script>", "<\\/script>")};
      },
    ]) {
      const frame = document.createElement("iframe");
      change(frame);
      document.body.append(frame);
    }
    window.ipc.postMessage(JSON.stringify({ token: "guess", id: "1", open: "https://forged.example/" }));
    await until(() => tried.includes("tried " + location.origin + "/frame"), "frame");
    await pause(500);

    let step = 0;
    const opens = async (action) => {
      action();
      step++;
      await until(() => count("opened") >= step, "page " + step);
    };
    await opens(() => link("https://example.org/plain").click());
    await opens(() => link("https://example.org/blank", (a) => (a.target = "_blank")).click());
    await opens(() => link("https://example.org/stopped", (a) => (a.onclick = (e) => e.stopPropagation())).click());
    // The handler of the page and the link both name the page.
    await opens(() =>
      link("https://example.org/both", (a) => {
        a.target = "_blank";
        a.onclick = () => {
          void window.phDesktop.openExternal(a.href);
          window.open(a.href);
        };
      }).click(),
    );
    await opens(() => {
      const outer = link("https://example.org/inner");
      const inner = document.createElement("b");
      outer.append(inner);
      inner.click();
    });
    link("https://example.org/handled", (a) => (a.onclick = (e) => e.preventDefault())).click();
    await opens(() => {
      link("#own").click();
      if (window.open("https://example.org/window") !== null) throw new Error("unexpected window");
    });
    // A key counts as well, and so does the middle button. A click that ends
    // the same action opens nothing more.
    const press = (type, Kind) =>
      document.body.dispatchEvent(new Kind(type, { bubbles: true, key: "o" }));
    for (const page of ["key", "other-key"])
      await opens(() => {
        press("keydown", KeyboardEvent);
        window.open("https://example.org/" + page);
      });
    await opens(() => {
      press("pointerdown", PointerEvent);
      window.open("https://example.org/press");
      link("https://example.org/release").click();
    });
    await opens(() =>
      link("https://example.org/middle").dispatchEvent(
        new MouseEvent("auxclick", { bubbles: true, composed: true, cancelable: true, button: 1 }),
      ),
    );
    // A second page needs a second click.
    let second;
    await opens(() =>
      link("#two", (a) => {
        a.onclick = () => {
          void window.phDesktop.openExternal("http://127.0.0.1:9/first");
          second = window.phDesktop.openExternal("https://example.org/second");
        };
      }).click(),
    );
    const blocked = await second.then(() => null, (e) => e.message);

    const refused = {};
    for (const url of [
      "file:///etc/hosts",
      "ph-test-scheme:run",
      "http://192.0.2.1/",
      "https://user:secret@example.org/",
      "not an address",
      "https://example.org/" + "\u0001".repeat(20000),
    ]) {
      const before = count("message");
      document.body.click();
      refused[url.slice(0, 30)] = await window.phDesktop.openExternal(url).then(() => null, (e) => e.message);
      await until(() => count("message") > before, "message for " + url);
    }
    for (const url of ["file:///etc/hosts", "ph-test-scheme:run", "mailto:a@example.org"]) {
      const before = count("message");
      link(url).click();
      await until(() => count("message") > before, "message for the link " + url);
    }
    // Only a click opens the browser. The page itself cannot leave the window.
    location.href = "https://example.org/script";
    location.href = "data:text/html,elsewhere";
    await pause(500);
    return { blocked, refused, keys: Object.keys(window.phDesktop), at: location.pathname };
    `,
  );
  assert.deepEqual(list(links.events, "opened"), [
    ...[
      "plain",
      "blank",
      "stopped",
      "both",
      "inner",
      "window",
      "key",
      "other-key",
      "press",
      "middle",
    ].map((path) => "https://example.org/" + path),
    "http://127.0.0.1:9/first",
  ]);
  const { result } = links.report;
  assert.match(result.blocked, /already opened/);
  assert.deepEqual(result.keys, ["openExternal"]);
  assert.equal(result.at, "/");
  for (const [url, message] of Object.entries(result.refused))
    assert.match(
      message ?? "",
      url.startsWith("https://user")
        ? /user name or a password/
        : url.startsWith("not") || url.includes("\u0001")
          ? /not valid/
          : url.startsWith("http:")
            ? /only https pages/
            : /only web pages/,
      url,
    );
  assert.equal(list(links.events, "message").length, 9);
  console.log(
    `PASS  One page for each click, nine refused addresses, and no access from a frame (another site: ${framed ? "loaded" : "refused"})`,
  );

  const folder = join(root, "saved");
  mkdirSync(folder);
  writeFileSync(join(folder, "Notes.sprint.phd"), "x".repeat(4096));
  const saved = await run(
    "save",
    `
    link("#picker").click();
    download("Notes.sprint.phd", "exported");
    await until(() => count("saved") === 1, "document");
    download("Research.zip", "folder");
    await until(() => count("saved") === 2, "folder");
    // The attachment client revokes its address after the click.
    download("Blue Hill.dat", "attachment", true);
    await until(() => count("saved") === 3, "attachment");
    link("data:text/csv,a%2Cb", (node) => (node.download = "Table.csv")).click();
    await until(() => count("saved") === 4, "file in an address");
    link("/large.bin").click();
    await until(() => count("saved") === 5, "large file");
    link("/broken.bin").click();
    await until(() => count("message") === 1, "failure");
    return { picker: "showSaveFilePicker" in window };
    `,
    ["--probe-save", folder],
  );
  assert.equal(saved.report.result.picker, false);
  assert.deepEqual(list(saved.events, "message"), [
    "The download of broken.bin failed",
  ]);
  const files = Object.fromEntries(
    readdirSync(folder).map((name) => [
      plain(name),
      readFileSync(join(folder, name)),
    ]),
  );
  assert.deepEqual(Object.keys(files).sort(), [
    "Blue Hill.dat",
    "Notes.sprint.phd",
    "Research.zip",
    "Table.csv",
    "large.bin",
  ]);
  assert.equal(files["Notes.sprint.phd"].toString(), "exported");
  assert.equal(files["Research.zip"].toString(), "folder");
  assert.equal(files["Blue Hill.dat"].toString(), "attachment");
  assert.equal(files["Table.csv"].toString(), "a,b");
  assert(files["large.bin"].equals(large));

  const cancelled = await run(
    "cancel",
    `
    download("Notes.sprint.phd", "again");
    await until(() => count("cancelled") === 1, "cancelled dialog");
    `,
  );
  assert.deepEqual(cancelled.events, [{ cancelled: "Notes.sprint.phd" }]);
  const refused = await run(
    "refuse",
    `
    download("Notes.sprint.phd", "again");
    await until(() => count("message") === 1, "failure");
    `,
    ["--probe-save", join(root, "missing")],
  );
  assert.match(
    list(refused.events, "message")[0],
    /^Could not save Notes\.sprint\.phd: /,
  );
  console.log(
    "PASS  Exports, a replaced file, an attachment and a large download, with no file after a cancel or a failure",
  );

  // The page draws by itself, so the window has nothing to do.
  const idle = await run(
    "idle",
    `
    const frames = async () => {
      const before = count("frames");
      window.ipc.postMessage('{"frames":true}');
      await until(() => count("frames") > before, "number of frames");
      return events.findLast((event) => "frames" in event).frames;
    };
    await frames();
    await pause(500);
    const before = await frames();
    await pause(3000);
    return (await frames()) - before;
    `,
  );
  const frames = idle.report.result;
  // Two frames belong to the question, and the system can cause a few. A timer
  // of 200 ms gave 15 more. On Linux the page gets its turns from the window:
  // about 46 frames here, and 180 if it never becomes quiet.
  const most = process.platform === "linux" ? 90 : 10;
  assert(frames <= most, String(frames));
  console.log(
    `PASS  A window without input drew ${frames} frames in 3 seconds`,
  );

  // The parent is gone before the window is there.
  await run("early", "return;", ["--parent"], {
    profile: "early",
    stopped: true,
  });
  assert.deepEqual(readdirSync(join(root, "early/webview")), []);
  console.log("PASS  A stop during the start opens no page");

  // A minimized window draws no frames. Its page goes on, and a stop from
  // outside ends the window in the normal way.
  const signal = (child) => child.kill("SIGTERM");
  const parent = (child) => child.stdin.end();
  for (const [name, stop, args] of [
    ...(process.platform === "win32" ? [] : [["SIGTERM", signal, []]]),
    ["the end of the parent", parent, ["--parent"]],
  ]) {
    const works = new Promise((done) => (hidden = done));
    let asked;
    await run(
      "stop",
      `
      window.ipc.postMessage('{"minimize":true}');
      await pause(1500);
      await window.phDesktop.openExternal("https://example.org/hidden");
      await fetch("/hidden");
      await new Promise(() => {});
      `,
      args,
      {
        input: "pipe",
        stopped: true,
        onEvent: async ({ minimized }, child) => {
          if (!minimized) return;
          const stops = Error("the page of a minimized window stopped");
          const limit = new Promise((_, fail) =>
            setTimeout(fail, 30000, stops).unref(),
          );
          await Promise.race([works, limit]);
          asked = performance.now();
          stop(child);
        },
      },
    );
    const took = Math.round(performance.now() - asked);
    console.log(
      `PASS  A minimized window talks to its page and ends ${took} ms after ${name}`,
    );
  }
} finally {
  for (const server of [site, other]) {
    server.closeAllConnections();
    server.close();
  }
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
