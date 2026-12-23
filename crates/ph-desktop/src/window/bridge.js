// Install before the site's first script, in the top frame only. The page gets
// `phDesktop.openExternal`, and a `launchQueue` with the documents that the
// system opens with the app. The token stays in this closure, so a frame cannot
// send a message that the host accepts.
((origin, token) => {
  if (window !== top || location.origin !== origin) return;
  const post = window.ipc.postMessage;
  const browse = window.open;
  const waiting = new Map();
  // What the person does now: a click or a key. It opens one page at most,
  // however many handlers see it.
  let click = {};
  const openExternal = (value) => {
    const url = String(value);
    const current = click;
    if (current.url === url) return current.opening;
    if (current.url !== undefined)
      return Promise.reject(new Error("This click already opened a page"));
    current.url = url;
    current.opening = new Promise((resolve, reject) => {
      const id = crypto.randomUUID();
      waiting.set(id, (error) => {
        waiting.delete(id);
        if (error === null) return resolve();
        // The person can try again.
        current.url = undefined;
        reject(new Error(error));
      });
      // The host refuses a longer address.
      post(JSON.stringify({ token, id, open: url.slice(0, 8193) }));
    });
    return current.opening;
  };
  Object.defineProperty(window, "phDesktop", {
    value: Object.freeze({ openExternal }),
  });
  Object.defineProperty(window, "__phDesktopReply", {
    value: (id, error) => waiting.get(id)?.(error),
  });

  // Connect takes documents through the File Handling API. No webview delivers
  // them, also not the one that has this object. The host sends each file in
  // parts when the page is ready for them.
  let consumer;
  let parts = [];
  const launches = [];
  const launch = () => {
    if (!consumer || !launches.length) return;
    const files = launches.splice(0).map((file) => ({
      kind: "file",
      name: file.name,
      getFile: () => Promise.resolve(file),
    }));
    consumer({ files });
  };
  Object.defineProperty(window, "launchQueue", {
    value: Object.freeze({
      setConsumer: (next) => {
        consumer = next;
        launch();
        post(JSON.stringify({ token, files: true }));
      },
    }),
  });
  Object.defineProperty(window, "__phDesktopFile", {
    value: (part, name, lastModified) => {
      parts.push(Uint8Array.from(atob(part), (char) => char.charCodeAt(0)));
      if (name === undefined) return;
      launches.push(new File(parts, name, { lastModified }));
      parts = [];
      launch();
    },
  });

  // The address of a link that leaves the site.
  const leaves = (value) => {
    try {
      const url = new URL(value, document.baseURI);
      const inside =
        url.origin === origin ||
        ["about:", "blob:", "data:", "javascript:"].includes(url.protocol);
      return inside ? undefined : url;
    } catch {
      return undefined;
    }
  };
  // The host shows why it refuses an address.
  const follow = (url) =>
    void openExternal(url.href).catch((error) => console.warn(error.message));
  // A handler can also open a page before the click event that ends the action.
  const begin = (event) => {
    if (!event.repeat) click = { begun: true };
  };
  addEventListener("pointerdown", begin, true);
  addEventListener("keydown", begin, true);
  const end = (event) => {
    if (!click.begun) click = {};
    click.begun = false;
    const current = click;
    const link = event
      .composedPath()
      .find((node) => node.localName === "a" || node.localName === "area");
    const url = leaves(link?.getAttribute("href") ?? "");
    if (!url) return;
    // The system must not start another program for a scheme.
    const web = /^https?:$/.test(url.protocol);
    if (!web) event.preventDefault();
    // The window refuses to go there. Wait for the handlers of the page,
    // which can do something else with the click.
    setTimeout(() => {
      if (web && event.defaultPrevented) return;
      if (current.url === undefined) follow(url);
    });
  };
  addEventListener("click", end, true);
  // The middle button opens a link as well.
  addEventListener(
    "auxclick",
    (event) => event.button === 1 && end(event),
    true,
  );
  window.open = function (value, ...rest) {
    const url = leaves(value ?? "");
    if (!url) return browse.call(window, value, ...rest);
    follow(url);
    return null;
  };
  // Each download goes through the save dialog of the host, which also reports
  // a failure. A page uses a download when there is no picker.
  delete window.showSaveFilePicker;
})(__PH_ORIGIN__, __PH_TOKEN__);
