// Several objects that are one server. The Worker in front finds the object
// with the drive of a request. It reads no query and no answer. A request that
// names no drive goes to the first object, the home, which knows the rest.
import * as log from "./log.mjs";

/** `MOST_OBJECTS` of crates/ph-api has the same number. */
const MOST = 32;
const HOME = 0;

/** The names of the objects. The first one has the name of the settings, so a
 * server with one object can get others and keeps its store. */
export function names(env, name) {
  const count = Number(env.PH_SWITCHBOARD_OBJECTS || 1);
  if (!Number.isInteger(count) || count < 1 || count > MOST)
    throw Error(
      `PH_SWITCHBOARD_OBJECTS has to be a number from 1 to ${MOST}, and is ${env.PH_SWITCHBOARD_OBJECTS}`,
    );
  return Array.from({ length: count }, (_, n) =>
    n ? `${name}-${n + 1}` : name,
  );
}

/** What an object needs to know about the others, for its program. */
export function others(env, id, name) {
  const all = names(env, name);
  const objects = env.SWITCHBOARD;
  const ids = all.map((name) => objects.idFromName(name));
  // One object can have any name, and asks nobody.
  const own = ids.length > 1 ? ids.findIndex((other) => other.equals(id)) : 0;
  if (own < 0)
    throw Error(
      "PH_SWITCHBOARD_OBJECTS is lower than before, and this object has drives",
    );
  return {
    /** The object with the packages of all. */
    home: ids[HOME].toString(),
    object: own,
    objects: ids.length,
    /** Only an object of this deployment has this way, and no client. */
    ask: (object, question) => objects.get(ids[object]).ask(question),
    send(object, url, headers, body) {
      const request = new Request(url, { method: "POST", headers, body });
      return objects.get(ids[object]).fetch(request);
    },
  };
}

/** The place of a drive that nobody has. `ph_wire::bucket` and the router of
 * Powerhouse select the same one. */
export function bucket(key, size) {
  let hash = 0x811c9dc5;
  for (let n = 0; n < key.length; n++)
    hash = Math.imul(hash ^ key.charCodeAt(n), 0x01000193) >>> 0;
  return hash % size;
}

const refusal = (status, code, message, headers) =>
  Response.json(
    { errors: [{ message, extensions: { code } }] },
    { status, headers },
  );

/** Where drives and documents are. A document never changes its object, but
 * another one can get its slug. An object without it says so: `forget`. */
const known = new Map();
const KNOWN = 10_000;

const DRIVE = /(?:^|\/)d\/([^/]+)\/?$/;
const FILE =
  /\/attachments\/(?!reservations(?:\/|$))[^/]+(?:\/download-target)?$/;
const UPLOAD = /\/attachments\/reservations(?:\/([^/]+))?$/;
const STORE = /\/operator\/(?:archive|move)$/;
const OBJECT = /^\/objects\/(\d+)(\/.*)$/;
/** The largest order for an upload, which has only a few names. */
const ORDER = 16 * 1024;

/** The document whose object has to take this upload. */
async function ordered(request) {
  // The clone keeps the bytes for the object, so this reads only a few.
  const reader = request.clone().body?.getReader();
  const parts = [];
  let size = 0;
  for (let part; reader && !(part = await reader.read()).done;) {
    parts.push(part.value);
    size += part.value.length;
    if (size > ORDER) {
      reader.cancel().catch(() => {});
      return;
    }
  }
  try {
    const text = await new Blob(parts).text();
    return JSON.parse(text).documentId;
  } catch {
    // The object refuses it.
  }
}
function decoded(text) {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
}

/** The number of the object and the path in an address of its own, for the
 * commands of an operator. Or it is an answer, or nothing. */
export function direct(url, ids) {
  const [, number, path] = OBJECT.exec(url.pathname) ?? [];
  const object = Number(number) - 1;
  if (!ids[object]) return;
  if (path.endsWith("/operator/move"))
    return refusal(
      400,
      "CANNOT_MOVE",
      "The move of a server with several objects does not work yet.",
    );
  return { object, path };
}

/**
 * The number of the object for this request, or an answer. The drive of the
 * address goes into the headers, because the object checks it there.
 */
export async function route(request, url, headers, objects, ids) {
  const ask = async (name, question, has) => {
    if (known.has(name)) return known.get(name);
    const answers = await Promise.allSettled(
      ids.map(async (id) =>
        has(JSON.parse(await objects.get(id).ask(question))),
      ),
    );
    const found = answers.findIndex(({ value }) => value);
    if (found >= 0) {
      if (known.size >= KNOWN) known.clear();
      known.set(name, found);
      return found;
    }
    const silent = answers.find(({ reason }) => reason);
    if (!silent) return;
    log.error(`An object gives no answer: ${silent.reason?.message}`);
    return refusal(
      503,
      "OBJECT_UNAVAILABLE",
      "An object of this server gives no answer, and it can have the document of this request. Try again later.",
      { "retry-after": "1" },
    );
  };
  const holding = async (name) => {
    const of = { documents: [name], jobs: [], channels: [] };
    const question = JSON.stringify({ kind: "holds", of });
    const has = ({ documents }) => documents.length > 0;
    const found = await ask(name, question, has);
    return found ?? bucket(name, ids.length);
  };

  const { pathname, searchParams } = url;
  if (STORE.test(pathname))
    return refusal(
      400,
      "OBJECT_NEEDED",
      `This server has ${ids.length} objects, and each one has a store of its own. Use the address ${url.origin}/objects/1 for the first one, up to /objects/${ids.length}, and do this for each of them.`,
    );
  const named = headers.get("drive-id") || searchParams.get("drive-id");
  if (named) {
    if (!headers.get("drive-id")) headers.set("drive-id", named);
    return holding(named);
  }
  const drive = DRIVE.exec(pathname)?.[1];
  if (drive) return holding(decoded(drive));
  if (FILE.test(pathname)) {
    const document = searchParams.get("documentId");
    return document ? holding(document) : HOME;
  }
  const upload = UPLOAD.exec(pathname);
  if (upload?.[1]) {
    const of = decoded(upload[1]);
    const question = JSON.stringify({ kind: "upload", of });
    return (await ask(`upload ${of}`, question, (has) => has)) ?? HOME;
  }
  if (upload && request.method === "POST") {
    const document = await ordered(request);
    if (document) return holding(String(document));
    return refusal(
      400,
      "DRIVE_NEEDED",
      "This server has several objects, and a file has to be in the one with its document. Name the drive in the Drive-Id header or in drive-id of the URL, or send the documentId.",
    );
  }
  return HOME;
}

/** The object of this request said that it does not have what it names. */
export function forget(url, headers) {
  known.delete(headers.get("drive-id"));
  known.delete(url.searchParams.get("documentId"));
  known.delete(decoded(DRIVE.exec(url.pathname)?.[1] ?? ""));
}
