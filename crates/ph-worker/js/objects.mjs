// Several objects that are one server. The Worker in front finds the object
// with the drive of a request. It reads no query and no answer. A request that
// names no drive goes to the first object, the home, which knows the rest.
import { Files } from "./files.mjs";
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
    /** The files of another object, for a drive that comes from it. */
    folder: (object) =>
      env.PH_ATTACHMENTS &&
      new Files(env.PH_ATTACHMENTS, ids[object].toString()),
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

/** Where drives and documents are. A move of a drive changes it, and another
 * document can get a slug. An object without it says so: `isMoved`. */
const known = new Map();
const KNOWN = 10_000;
/** The names that no object has, with the end of this knowledge. A client that
 * repeats a wrong name asks nobody again meanwhile. */
const missing = new Map();
const MISSING = 3000;
/** The names that somebody may have made since a question about them began. */
let made = 0;

/** Each question goes to all objects and starts those that sleep, before one of
 * them checks who asks. So an isolate has so many open questions at most, and
 * so many of one client. */
const OPEN = 100;
const EACH = 25;
/** An object that gives no answer for so long is silent. */
const PATIENCE = 10_000;
/** The open questions by name. Others with the same name wait for the answer.
 * An isolate cannot use the promise of another request, so they look at it
 * again and again. */
const asking = new Map();
/** The same for the names that an object had, so that they do not wait for
 * unknown ones. Each of these questions has a key of its own. */
const again = new Map();
const LOOK = 20;
/** The platform can end a request without a word if its client leaves. Its
 * question then shows no life any more, and counts for nobody. */
const BEAT = 250;
const LIFE = 1000;
const lives = (turn) => turn !== undefined && turn.seen + LIFE > Date.now();

/** `ph_wire::validate_name`: whether this can be an ID or a slug. */
const CONTROL = /\p{Cc}/u;
const valid = (name) =>
  name.trim() !== "" &&
  !CONTROL.test(name) &&
  new TextEncoder().encode(name).length <= 512;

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

/** No object answers for the drive now. */
const MOVING = "moving";
const moving = () =>
  refusal(
    503,
    "DRIVE_MOVING",
    "The drive moves to another object of this server. Send the request again.",
    { "retry-after": "1" },
  );

/** Too many names wait for an answer of the objects. */
const BUSY = "busy";
const busy = () =>
  refusal(
    503,
    "SERVER_BUSY",
    "The server looks for the drives of many other requests at the moment. Send the request again.",
    { "retry-after": "1" },
  );

/** An object that can have the document gives no answer. */
const SILENT = "silent";
const unavailable = () =>
  refusal(
    503,
    "OBJECT_UNAVAILABLE",
    "An object of this server gives no answer, and it can have the document of this request. Try again later.",
    { "retry-after": "1" },
  );

/** An object has only the mark of an erased document. Another one can have the
 * same. */
const ERASED = "erased";

/** What the objects say together: the number of the one that has it, or
 * `MOVING`, or `SILENT`, or nothing if none has it. The first yes is enough. */
async function hear(objects, ids, question, has) {
  const answers = ids.map(() => SILENT);
  let limit;
  await new Promise((resolve) => {
    limit = setTimeout(() => {
      log.error("An object gives no answer in time");
      resolve();
    }, PATIENCE);
    const all = ids.map(async (id, n) => {
      try {
        answers[n] = has(JSON.parse(await objects.get(id).ask(question)));
        if (answers[n] === true) resolve();
      } catch (error) {
        log.error(`An object gives no answer: ${error?.message}`);
      }
    });
    Promise.all(all).then(resolve);
  });
  clearTimeout(limit);
  for (const yes of [true, ERASED])
    if (answers.includes(yes)) return answers.indexOf(yes);
  return [MOVING, SILENT].find((other) => answers.includes(other));
}
/** The same with a place among the open questions, or `BUSY` without one. */
async function ask(objects, ids, question, has, open, key, client) {
  let own = 0;
  for (const [key, turn] of open)
    if (!lives(turn)) open.delete(key);
    else if (client && turn.client === client) own++;
  if (open.size >= OPEN || own >= EACH) return BUSY;
  // The others read `answer`, which can also be nothing.
  const turn = { client, made, seen: Date.now(), done: false };
  open.set(key, turn);
  const beat = setInterval(() => (turn.seen = Date.now()), BEAT);
  try {
    turn.answer = await hear(objects, ids, question, has);
    turn.done = true;
    return turn.answer;
  } finally {
    clearInterval(beat);
    if (open.get(key) === turn) open.delete(key);
  }
}
const refusals = { [MOVING]: moving, [BUSY]: busy, [SILENT]: unavailable };
const told = (answer) => refusals[answer]?.() ?? answer;

/** The number of the object with this name, with what this isolate knows, or a
 * refusal, or nothing. */
async function find(objects, ids, name, question, has, client) {
  const began = made;
  let turn;
  for (;;) {
    if (known.has(name)) return known.get(name);
    if (missing.get(name) > Date.now()) return;
    // "Nobody" can be old if somebody made it before this request came.
    if (turn?.done && (turn.answer !== undefined || turn.made >= began))
      return told(turn.answer);
    turn = asking.get(name);
    if (!lives(turn)) break;
    await new Promise((resolve) => setTimeout(resolve, LOOK));
  }
  const before = made;
  const found = await ask(objects, ids, question, has, asking, name, client);
  if (typeof found === "number") {
    if (known.size >= KNOWN) known.clear();
    known.set(name, found);
  } else if (found === undefined && made === before) {
    if (missing.size >= KNOWN) missing.clear();
    missing.set(name, Date.now() + MISSING);
  }
  return told(found);
}
/** The question for the object with this drive or document. */
const holds = (name) => {
  const of = { documents: [name], jobs: [], channels: [] };
  return JSON.stringify({ kind: "holds", of });
};
const holding = ({ documents, moving, erased }) => {
  if (documents.length) return erased?.length ? ERASED : true;
  return moving?.length > 0 && MOVING;
};

/**
 * The object for this request: its number and the `name` that it has to know.
 * Or it is an answer. The drive of the address goes into the headers, because
 * the object checks it there.
 */
export async function route(request, url, headers, objects, ids) {
  // The platform writes it.
  const client = headers.get("cf-connecting-ip") ?? undefined;
  const home = { to: HOME };
  const holder = async (name) => {
    // No object can have it, and the first one says so.
    if (!valid(name)) return home;
    const found = await find(objects, ids, name, holds(name), holding, client);
    if (found instanceof Response) return found;
    if (found !== undefined) return { to: found, name, client };
    return { to: bucket(name, ids.length), absent: true };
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
    return holder(named);
  }
  const drive = DRIVE.exec(pathname)?.[1];
  if (drive) return holder(decoded(drive));
  if (FILE.test(pathname)) {
    const document = searchParams.get("documentId");
    return document ? holder(document) : home;
  }
  const upload = UPLOAD.exec(pathname);
  if (upload?.[1]) {
    const of = decoded(upload[1]);
    const question = JSON.stringify({ kind: "upload", of });
    const name = `upload ${of}`;
    const found = await find(
      objects,
      ids,
      name,
      question,
      (has) => has,
      client,
    );
    return found instanceof Response ? found : { to: found ?? HOME };
  }
  if (upload && request.method === "POST") {
    const document = await ordered(request);
    if (document) return holder(String(document));
    return refusal(
      400,
      "DRIVE_NEEDED",
      "This server has several objects, and a file has to be in the one with its document. Name the drive in the Drive-Id header or in drive-id of the URL, or send the documentId.",
    );
  }
  return home;
}

/** The answer if the object does not have what a request names, but another one
 * has it now. The body of the request is gone, so the client sends it again. */
export async function isMoved({ to, name, client }, status, objects, ids) {
  if (name === undefined || (status !== 421 && status !== 404)) return;
  const key = Symbol();
  const now = await ask(objects, ids, holds(name), holding, again, key, client);
  // Another object can have it, so the answer of this one can be wrong.
  if (now === BUSY) return busy();
  if (now === to) return;
  known.delete(name);
  if (typeof now !== "number") return told(now);
  known.set(name, now);
  return moving();
}

/** Any request that writes can have made a drive or given a slug. This isolate
 * then finds it at once. */
export function isMade(method, status) {
  if (method !== "POST" || status >= 300) return;
  made++;
  missing.clear();
}
