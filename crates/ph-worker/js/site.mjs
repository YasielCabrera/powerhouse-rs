// What the Worker in front answers itself: the pages of the Connect site with
// their security policy, its configuration, and a static file under a path that
// the platform does not know. The platform serves all other files without any
// code. Only the ids of drives need the object, once in each isolate.
import * as log from "./log.mjs";

/** `Bundle::publish` in crates/ph-connect writes this file. */
const SITE = "/__ph/site.json";
/** The files for the Worker, which no client gets. */
const HIDDEN = /^\/__ph\//;
const [SHELL, CONFIG] = ["index.html", "powerhouse.config.json"];
/** The files of the explorer and of the page for administrators. */
const OWN = /^\/(explorer\/assets\/v1\/[^/]+|admin\.(css|js))$/;

/** The path as the platform looks it up. */
function decoded(path) {
  try {
    return decodeURIComponent(path);
  } catch {
    return path;
  }
}
function asset(env, path, init) {
  const url = new URL("https://assets/");
  // A path can start with `//`, which is a host in other places. The platform
  // sends a client from any other form of a name to this one.
  url.pathname = decoded(path).split("/").map(encodeURIComponent).join("/");
  return env.ASSETS.fetch(new Request(url, init));
}

/** What `ph-rs cloud` wrote about the site that the settings name, as text. */
export async function published(env) {
  if (!env.PH_CONFIG?.server?.connect?.bundle || !env.ASSETS) return;
  const answer = await asset(env, SITE);
  if (answer.ok) return answer.text();
  await answer.body?.cancel();
  // Another answer says nothing about the site, so the next request asks again.
  if (answer.status !== 404)
    throw Error(`The static files answer with the status ${answer.status}`);
}
/** Whether the deployment gave what a server needs. If not, the page of the
 * object tells what is missing. `Config::for_worker` has the same rules. */
function complete({ PH_RENOWN_PRIVATE_KEY: key, PH_CONFIG: config, ...env }) {
  const address = env.PH_SWITCHBOARD_PUBLIC_URL?.trim();
  const { policy, admins } = config?.authorization ?? {};
  const asked = env.ADMINS !== undefined && !/[^\s,]/.test(env.ADMINS);
  return (
    key &&
    (address || config?.server?.publicUrl) &&
    !(asked && !admins?.length && policy !== "OPEN")
  );
}
/** The same for this isolate, whose files never change. */
let known;
async function site(env) {
  known ??= published(env).then((text) => text && JSON.parse(text));
  try {
    return await known;
  } catch (error) {
    known = undefined;
    throw error;
  }
}
/** The configurations with the ids of the drives, by the name of the object. */
const configurations = new Map();

/** The same rule as on a native server: a page only for a person. */
function acceptsHtml(headers) {
  return (headers.get("accept") ?? "").split(",").some((value) => {
    const [mime, ...rest] = value.split(";").map((part) => part.trim());
    const weights = rest.filter((part) => part.startsWith("q="));
    return (
      mime.toLowerCase() === "text/html" &&
      weights.every((part) => Number(part.slice(2)) > 0)
    );
  });
}

function send({ method, headers }, { text, mime, etag, policy }, varies) {
  const own = new Headers({
    etag,
    "cache-control": "no-cache",
    "x-content-type-options": "nosniff",
    "referrer-policy": "same-origin",
  });
  if (varies) own.set("vary", "Accept");
  if (policy) own.set("content-security-policy", policy);
  const plain = (tag) => tag.trim().replace(/^W\//, "");
  const stored = (headers.get("if-none-match") ?? "").split(",").map(plain);
  if (stored.includes("*") || stored.includes(plain(etag)))
    return new Response(null, { status: 304, headers: own });
  own.set("content-type", mime);
  return new Response(method === "HEAD" ? null : text, { headers: own });
}

/**
 * The answer to a request that does not need the object, or nothing. `name` is
 * the one of the object. `configuration` asks it for the configuration, and
 * gives nothing while the server cannot answer.
 */
async function find(request, env, name, configuration) {
  const { method, headers, url } = request;
  if (!["GET", "HEAD"].includes(method) || !env.ASSETS || !complete(env))
    return;
  const { pathname: full, search } = new URL(url);
  const prefix = env.PH_CONFIG?.server?.prefix ?? "";
  if (full !== prefix && !full.startsWith(prefix + "/")) return;
  const here = full.slice(prefix.length) || "/";
  if (HIDDEN.test(decoded(full)) || HIDDEN.test(decoded(here))) return;
  const file = async (path) => {
    const answer = await asset(env, path, {
      method,
      headers,
      redirect: "manual",
    });
    if (answer.ok || answer.status === 304) return answer;
    await answer.body?.cancel();
  };
  if (OWN.test(here)) return file(here);
  const app = await site(env);
  if (!app) return;
  const inside = [here, full].find((path) => path.startsWith(app.base));
  if (inside === undefined) {
    const bare = [here, full].includes(app.base.slice(0, -1));
    if (!bare && !(here === "/" && acceptsHtml(headers))) return;
    const location = app.base + search;
    return new Response(null, { status: 307, headers: { location } });
  }
  const path = inside.slice(app.base.length);
  if (!path) return send(request, app.pages[SHELL], true);
  if (path === CONFIG && app.drives) {
    const own = configurations.get(name) ?? (await configuration());
    if (!own) return;
    // After a deployment, the object can still be the one of the last version.
    if (own.settings === app.settings) configurations.set(name, own);
    return send(request, own.page);
  }
  if (Object.hasOwn(app.pages, path)) return send(request, app.pages[path]);
  const [first] = path.split("/");
  if (app.reserved.includes(first)) return;
  const drive = first === "d";
  const found = drive ? undefined : await file(app.base + path);
  if (found) return found;
  if (/^(__|\.)/.test(path) || !acceptsHtml(headers)) return;
  // A JSON request for /d/{id} still reaches the server.
  if (drive || !path.split("/").at(-1).includes("."))
    return send(request, app.pages[SHELL], true);
}

/** The same, with a line in the log. */
export async function answer(request, ...rest) {
  const began = Date.now();
  const found = await find(request, ...rest);
  if (found) log.request(request.method, "(static)", found.status, began);
  return found;
}
