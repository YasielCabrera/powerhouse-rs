// The same few actions in a tab of released Safari and in one of Playwright.
// Only Playwright has locators, so all find an element with a function that
// runs in the page.
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createServer as createHttpServer } from "node:http";
import { createServer } from "node:net";
import { basename } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { launch } from "../../ph-connect-worker/tests/launch.mjs";

const element = "element-6066-11e4-a52e-4f735466cecf";
// A runner in the cloud can stop for many seconds.
const limit = process.env.CI ? 180000 : 25000;
const kinds = {
  button: "button,[role=button]",
  link: "a[href]",
  field: "input,textarea",
  heading: "h1,h2,h3,h4,h5,h6",
  text: "body *",
};

function locate(selector, kind, name, reachable) {
  const words = (text) => (text ?? "").replace(/\s+/g, " ").trim();
  const label = (node) =>
    words(
      node.getAttribute("aria-label") ??
        node.labels?.[0]?.textContent ??
        node.placeholder ??
        node.textContent,
    );
  const found = [...document.querySelectorAll(selector)].filter((node) => {
    // A file field is often hidden behind its label.
    if (node.type !== "file" && !node.checkVisibility()) return false;
    if (kind === "text") return words(node.textContent) === name;
    if (kind === "link") return label(node).startsWith(name);
    return label(node) === name || words(node.textContent) === name;
  });
  // The innermost element with this text. A menu that is closed can have the
  // same one outside its visible part.
  return found.find((node) => {
    if (found.some((other) => other !== node && node.contains(other)))
      return false;
    if (!reachable) return true;
    node.scrollIntoView({ block: "nearest" });
    const { x, y, width, height } = node.getBoundingClientRect();
    const top = document.elementFromPoint(x + width / 2, y + height / 2);
    return (node.closest("button,a,label") ?? node).contains(top);
  });
}

/** Types into the field that has the focus. */
const insert = (field, text) => {
  field.focus();
  field.select();
  document.execCommand("insertText", false, text);
};
/** Gives a file to a field, as a drop on it does. */
const give = (field, name, bytes) => {
  const files = new DataTransfer();
  const data = Uint8Array.from(atob(bytes), (c) => c.charCodeAt(0));
  files.items.add(new File([data], name));
  field.files = files.files;
  field.dispatchEvent(new Event("change", { bubbles: true }));
};

class Tab {
  /** Waits until `check` in the page gives a value, and returns it. */
  async until(check, ...args) {
    const label = String(check).replace(/\s+/g, " ").slice(0, 160);
    return this.#poll(label, args, () => this.evaluate(check, ...args));
  }
  async #poll(label, args, check) {
    const end = Date.now() + limit;
    let problem;
    for (;;) {
      try {
        const value = await check();
        if (value) return value;
        problem = undefined;
      } catch (error) {
        // The page can load again at any moment.
        problem = error;
      }
      if (Date.now() > end)
        throw Error("Not in time: " + label + " " + JSON.stringify(args), {
          cause: problem,
        });
      await wait(200);
    }
  }
  find(kind, name) {
    return this.#poll(kind, [name], () =>
      this.query(locate, kinds[kind], kind, name),
    );
  }
  async has(kind, name) {
    return !!(await this.query(locate, kinds[kind], kind, name));
  }
  async click(kind, name) {
    // An element can move or disappear between the two steps.
    await this.#poll("click " + kind, [name], async () => {
      const node = await this.query(locate, kinds[kind], kind, name, true);
      if (node) await this.press(node);
      return node;
    });
  }
  async type(name, text) {
    await this.#poll("type", [name], async () => {
      await this.keys(await this.find("field", name), text);
      return true;
    });
  }
}

/** Playwright, to work on the check without Safari. */
export async function playwright(browserName, profile, phone) {
  const context = await launch(browserName, profile, { loopbackOnly: true });
  await context.route("https://**", (route) => route.abort());
  class Page extends Tab {
    constructor(page) {
      super();
      this.page = page;
      page.setDefaultTimeout(20000);
      if (phone) page.setViewportSize({ width: 402, height: 874 });
      page.on("pageerror", (error) => console.warn("exception", error.message));
    }
    goto = (url) => this.page.goto(url, { waitUntil: "domcontentloaded" });
    reload = () => this.page.reload({ waitUntil: "domcontentloaded" });
    url = async () => this.page.url();
    evaluate = (run, ...args) =>
      this.page.evaluate(`(${run})(...${JSON.stringify(args)})`);
    query = async (run, ...args) =>
      (
        await this.page.evaluateHandle(`(${run})(...${JSON.stringify(args)})`)
      ).asElement();
    press = (node) => node.click({ timeout: 2000 });
    keys = async (node, text) => {
      await node.selectText();
      await this.page.keyboard.type(text);
    };
    upload = (node, path) => node.setInputFiles(path);
    screenshot = async () => this.page.screenshot();
    close = () => this.page.close();
  }
  return {
    version: browserName + " " + context.browser()?.version(),
    keeps: true,
    tab: async (url) => {
      const page = new Page(await context.newPage());
      await page.goto(url);
      return page;
    },
    quit: () => context.close(),
  };
}

/**
 * Safari on this Mac through its driver, which clicks and types as a person
 * does. Each session starts with an empty profile and ends with it.
 */
export async function driven() {
  const free = createServer().listen(0, "127.0.0.1");
  await once(free, "listening");
  const { port } = free.address();
  free.close();
  const driver = spawn("safaridriver", ["-p", String(port)], {
    stdio: "inherit",
  });
  const call = async (method, path, body) => {
    const response = await fetch(`http://127.0.0.1:${port}/session${path}`, {
      method,
      headers: { "content-type": "application/json" },
      body: body && JSON.stringify(body),
      signal: AbortSignal.timeout(120000),
    });
    const { value } = await response.json();
    if (value?.error)
      throw Error(value.error + ": " + String(value.message).slice(0, 400));
    return value;
  };
  let session, at, current;
  try {
    for (let attempt = 0; !session; attempt++) {
      try {
        session = await call("POST", "", {
          capabilities: {
            alwaysMatch: { browserName: "safari" },
          },
        });
      } catch (error) {
        // The driver needs a moment before it listens.
        if (attempt === 50 || error.message !== "fetch failed") throw error;
        await wait(200);
      }
    }
    at = "/" + session.sessionId;
    await call("POST", at + "/timeouts", { script: 45000, pageLoad: 60000 });
    current = await call("GET", at + "/window");
  } catch (error) {
    driver.kill();
    throw error;
  }
  let first = current;
  class Page extends Tab {
    constructor(handle) {
      super();
      this.handle = handle;
    }
    async #call(method, path, body) {
      if (current !== this.handle)
        await call("POST", at + "/window", { handle: this.handle });
      current = this.handle;
      return call(method, at + path, body);
    }
    goto = (url) => this.#call("POST", "/url", { url });
    reload = () => this.#call("POST", "/refresh", {});
    url = () => this.#call("GET", "/url");
    evaluate = async (run, ...args) => {
      const { value, error } = await this.#call("POST", "/execute/async", {
        script: `const args = [...arguments], done = args.pop();
          Promise.resolve().then(() => (${run})(...args))
            .then((value) => done({ value }), (error) => done({ error: String(error) }));`,
        args,
      });
      if (error) throw Error(error);
      return value;
    };
    query = async (run, ...args) =>
      (
        await this.#call("POST", "/execute/sync", {
          script: `return (${run})(...arguments) ?? null;`,
          args,
        })
      )?.[element];
    press = (node) => this.#call("POST", `/element/${node}/click`, {});
    #on = (run, node, ...args) =>
      this.#call("POST", "/execute/sync", {
        script: `return (${run})(...arguments);`,
        args: [{ [element]: node }, ...args],
      });
    keys = async (node, text) => {
      await this.press(node);
      await this.#on((field) => field.select(), node);
      await this.#call("POST", `/element/${node}/value`, { text });
      const typed = () => this.#on((field) => field.value, node);
      for (let turn = 0; (await typed()) !== text; turn++) {
        if (turn === 25) {
          console.log("The driver did not type into a field, the page did");
          return this.#on(insert, node, text);
        }
        await wait(200);
      }
    };
    // Safari cannot read a file that its driver chose, also in an empty page.
    upload = (node, path) =>
      this.#on(give, node, basename(path), readFileSync(path, "base64"));
    screenshot = async () =>
      Buffer.from(await this.#call("GET", "/screenshot"), "base64");
    close = async () => {
      await this.#call("DELETE", "/window");
      current = undefined;
    };
  }
  const { browserVersion, platformName, ...rest } = session.capabilities;
  return {
    version: `Safari ${browserVersion}, ${platformName} ${rest["safari:platformVersion"] ?? ""}`,
    capabilities: session.capabilities,
    tab: async (url) => {
      const handle =
        first ??
        (await call("POST", at + "/window/new", { type: "tab" })).handle;
      first = undefined;
      const page = new Page(handle);
      await page.goto(url);
      return page;
    },
    quit: async () => {
      try {
        await call("DELETE", at);
      } finally {
        driver.kill();
      }
      if (driver.exitCode === null && driver.signalCode === null)
        await once(driver, "close");
    },
  };
}

// Safari shows nothing of a normal window to a program. The page itself asks
// this process for its next action, also while the site has no server.
function guide(address) {
  const nodes = [];
  const load = crypto.randomUUID();
  const tab = (sessionStorage.phTab ??= crypto.randomUUID());
  window.phGuide = { nodes };
  const ask = async (answer) => {
    try {
      const body = JSON.stringify({ tab, load, url: location.href, answer });
      const response = await fetch(address, { method: "POST", body });
      const { id, code } = await response.json();
      if (!id) return ask();
      let result;
      try {
        result = { id, value: await (0, eval)(code) };
      } catch (error) {
        result = { id, error: String(error) };
      }
      return ask(result);
    } catch {
      setTimeout(ask, 300, answer);
    }
  };
  ask();
}
/** The script for the page of a site that `guided` opens. */
export const script = (address) =>
  `<script>(${guide})(${JSON.stringify(address)})</script>`;

/** Waits for the pages with the script. It stays while the browser restarts. */
export async function guides() {
  const pages = new Map();
  const waiting = [];
  const server = createHttpServer(async (request, response) => {
    response.setHeader("access-control-allow-origin", "*");
    const body = await new Response(request).json().catch(() => {});
    if (!body) return response.end();
    if (!pages.has(body.tab)) {
      // A tab that an earlier run of the browser left open.
      if (!waiting.length) return response.end("{}");
      pages.set(body.tab, waiting.shift());
    }
    pages.get(body.tab).asks(body, response);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    address: `http://127.0.0.1:${server.address().port}/`,
    waiting,
    close: () => server.close() && server.closeAllConnections(),
  };
}

/**
 * Starts a new iPhone simulator with the newest iOS of this Mac, and removes it
 * with `close`. Its first page and its first service worker take minutes, and
 * a service worker of a page that is busy then never starts. So open an empty
 * page with one here.
 */
export async function iphone() {
  const simctl = (...args) =>
    execFileSync("xcrun", ["simctl", ...args], {
      encoding: "utf8",
      // The first start of a simulator takes minutes.
      timeout: 600000,
      maxBuffer: 1e8,
    });
  const { runtimes } = JSON.parse(simctl("list", "runtimes", "-j"));
  const { devices } = JSON.parse(simctl("list", "devices", "available", "-j"));
  const found = runtimes
    .filter((runtime) => runtime.platform === "iOS")
    .sort((a, b) =>
      b.version.localeCompare(a.version, undefined, { numeric: true }),
    )
    .flatMap(({ identifier, version }) =>
      (devices[identifier] ?? []).map((device) => ({
        ...device,
        version,
        runtime: identifier,
      })),
    )
    .find((device) => device.name.startsWith("iPhone"));
  if (!found) throw Error("Xcode has no iPhone simulator");
  const id = simctl(
    ...["create", "Safari test", found.deviceTypeIdentifier, found.runtime],
  ).trim();
  const close = () => {
    spawnSync("xcrun", ["simctl", "shutdown", id]);
    simctl("delete", id);
  };
  try {
    simctl("bootstatus", id, "-b");
    await firstPage((address) => simctl("openurl", id, address));
  } catch (error) {
    close();
    throw error;
  }
  return { id, name: `${found.name}, iOS ${found.version}`, close };
}

/** Opens an empty page and waits until its service worker runs. */
async function firstPage(open) {
  const server = createHttpServer((request, response) => {
    if (request.url === "/shown") server.emit("shown");
    const worker = request.url === "/worker.js";
    const type = worker ? "text/javascript" : "text/html";
    response.setHeader("content-type", type);
    response.end(
      worker
        ? "// A service worker can be empty."
        : `<script>
            navigator.serviceWorker.register("/worker.js");
            navigator.serviceWorker.ready.then(() => fetch("/shown"));
          </script>`,
    );
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  const shown = once(server, "shown", { signal: AbortSignal.timeout(600000) });
  shown.catch(() => {});
  try {
    for (let attempt = 1; ; attempt++) {
      try {
        open(`http://127.0.0.1:${server.address().port}/`);
        break;
      } catch (error) {
        if (attempt === 10) throw error;
        await wait(5000);
      }
    }
    await shown;
  } finally {
    server.close();
    server.closeAllConnections();
  }
}

/**
 * A normal window of Safari, with the profile that stays after it quits.
 * `simulator` is what `iphone` returned.
 */
export async function guided({ waiting }, simulator) {
  const simctl = (command, ...args) =>
    execFileSync("xcrun", ["simctl", command, simulator.id, ...args], {
      encoding: "utf8",
      timeout: 120000,
    });
  const show = (url) =>
    simulator
      ? simctl("openurl", url)
      : execFileSync("open", ["-a", "Safari", url]);
  class Page extends Tab {
    #seen; // The last request of the page.
    #running; // The command that the page has now.
    #next; // The command for its next request.
    #count = 0;
    asks(body, response) {
      const { load, answer } = body;
      const running = this.#running;
      if (running && (answer?.id === running.id || load !== running.load)) {
        this.#running = undefined;
        if (answer?.id !== running.id)
          running.no(Error("The page loaded again"));
        else if (answer.error) running.no(Error(answer.error));
        else running.ok(answer.value);
      }
      this.#seen?.response.end("{}");
      this.#seen = { ...body, response };
      // Answer in time, also when there is nothing to do.
      const timer = setTimeout(() => response.end("{}"), 5000);
      response.on("close", () => {
        clearTimeout(timer);
        if (this.#seen?.response === response) this.#seen.gone = true;
      });
      this.#send();
    }
    #send() {
      if (!this.#next || !this.#seen || this.#seen.gone) return;
      const { id, code } = this.#next;
      this.#running = { ...this.#next, load: this.#seen.load };
      this.#next = undefined;
      this.#seen.response.end(JSON.stringify({ id, code }));
    }
    #run(code) {
      return new Promise((ok, no) => {
        const id = ++this.#count;
        const end = setTimeout(() => {
          this.#next = this.#running = undefined;
          no(Error("The page does not answer"));
        }, 30000);
        const settle = (then) => (value) => {
          clearTimeout(end);
          then(value);
        };
        this.#next = { id, code, ok: settle(ok), no: settle(no) };
        this.#send();
      });
    }
    async #leave(code) {
      const before = this.#seen.load;
      // The next page can ask before this one has answered.
      await this.#run(code).catch((error) => {
        if (this.#seen.load === before) throw error;
      });
      await this.loaded(before);
    }
    get opened() {
      return !!this.#seen;
    }
    async loaded(before) {
      for (const end = Date.now() + limit; this.#seen?.load === before;) {
        if (Date.now() > end) throw Error("The page did not open");
        await wait(100);
      }
    }
    goto = (url) =>
      this.#leave(`void setTimeout(() => {
        const to = ${JSON.stringify(url)};
        if (location.href === to) location.reload(); else location.href = to;
      })`);
    reload = () => this.#leave("void setTimeout(() => location.reload())");
    url = async () => this.#seen.url;
    evaluate = (run, ...args) =>
      this.#run(`(${run})(...${JSON.stringify(args)})`);
    query = async (run, ...args) =>
      (await this.#run(`(() => {
        const node = (${run})(...${JSON.stringify(args)});
        return node && phGuide.nodes.push(node);
      })()`)) || undefined;
    press = (node) =>
      this.evaluate((node) => {
        const target = phGuide.nodes[node - 1];
        const options = { bubbles: true, cancelable: true, composed: true };
        for (const type of ["pointerdown", "mousedown", "pointerup", "mouseup"])
          target.dispatchEvent(
            new (type.startsWith("p") ? PointerEvent : MouseEvent)(
              type,
              options,
            ),
          );
        target.click();
      }, node);
    #on = (run, node, ...args) =>
      this.#run(
        `(${run})(phGuide.nodes[${node - 1}], ...${JSON.stringify(args)})`,
      );
    keys = (node, text) => this.#on(insert, node, text);
    upload = (node, path) =>
      this.#on(give, node, basename(path), readFileSync(path, "base64"));
    screenshot = async () => {
      const path = "target/safari-window.png";
      if (simulator) simctl("io", "screenshot", path);
      else execFileSync("screencapture", ["-x", path]);
      return readFileSync(path);
    };
    close = () => this.evaluate(() => void setTimeout(() => window.close()));
  }
  return {
    version: "Safari on " + (simulator?.name ?? "macOS"),
    keeps: true,
    tab: async (url) => {
      const page = new Page();
      waiting.push(page);
      // A slow simulator can report a timeout, also when it opens the page
      // some time later. A second tab with the page gets no commands.
      for (let attempt = 1; ; attempt++) {
        try {
          show(url);
          break;
        } catch (error) {
          if (!simulator || attempt === 4) throw error;
          await wait(5000);
          if (page.opened) break;
          console.log("The simulator did not open the page. Attempt", attempt);
        }
      }
      await page.loaded(undefined);
      return page;
    },
    quit: async () => {
      if (simulator) simctl("terminate", "com.apple.mobilesafari");
      // Only a person can permit a program to send "Quit" to Safari. pkill
      // finds nothing when Safari has ended.
      else
        for (
          let turn = 0;
          !spawnSync("pkill", ["-x", "Safari"]).status;
          turn++
        ) {
          if (turn === 60) throw Error("Safari did not quit");
          await wait(1000);
        }
      await wait(3000);
    },
  };
}
