import { showProblem } from "../../ph-connect/js/problem.mjs";

// Connect reads this choice and keeps it. The first name is its own.
const MODE = "reactorClient";
const online = () => {
  const chosen = new URLSearchParams(location.search).get(MODE);
  return (chosen ?? localStorage.getItem("ph:" + MODE)) === "remote";
};

// A browser reads the options before it refuses the address, so no worker
// starts. It reads the type only if it knows shared workers with modules.
export function sharedModules() {
  let known = false;
  try {
    new SharedWorker("http://[", {
      get type() {
        known = true;
        return "module";
      },
    });
  } catch {}
  return known;
}

// What the site needs in any mode, also from the code of TypeScript.
const modern = () =>
  Boolean(Promise.withResolvers && URL.canParse && AbortSignal.any);

// Whether this browser can have a local workspace. If not, the site can offer
// its remote drives alone. Without them it can only name other browsers.
export async function localWorkspace(namespace) {
  const mark = "ph-connect:online:" + namespace;
  const supported = modern();
  if (supported && sharedModules()) {
    try {
      // This browser had no local workspace before its last update.
      if (localStorage.getItem(mark)) {
        localStorage.removeItem(mark);
        localStorage.removeItem("ph:" + MODE);
      }
    } catch {}
    return true;
  }
  try {
    if (supported && online()) return false;
  } catch {}
  const settings = await fetch(
    new URL("../powerhouse.config.json", import.meta.url),
  )
    .then((response) => response.json())
    .catch(() => ({}));
  const { remoteBackends } = settings.connect?.instance ?? {};
  const remote = supported && remoteBackends?.length > 0;
  const text =
    "This browser cannot keep documents for this site. Use Chrome or Edge 120, Firefox 124, Safari 17.4 or Chrome 148 for Android, or a later version.";
  showProblem(
    "ph-boot-error",
    remote
      ? [
          text,
          "You can also work online. Your documents then stay on the server, and you need a connection.",
        ]
      : [text],
    remote
      ? {
          "Work online": () => {
            try {
              localStorage.setItem(mark, "1");
            } catch {}
            const url = new URL(location.href);
            url.searchParams.set(MODE, "remote");
            location.replace(url);
            return false;
          },
        }
      : {},
  );
  throw Error("This browser cannot run the worker of the site");
}
