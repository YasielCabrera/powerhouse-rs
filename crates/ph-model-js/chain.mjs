// Reduces many actions one after the other, for a replay or for a server far
// away. One message has the first state and all actions, and each answer has
// only what its action changed. The result is the same as with one message for each
// action: every reducer gets values that came out of JSON, with the keys in the
// order of the server.

/** The order of the keys in the server, which is the one of UTF-8. */
function order(a, b) {
  const surrogates = /[\ud800-\udfff]/;
  if (surrogates.test(a) || surrogates.test(b))
    return Buffer.compare(Buffer.from(a), Buffer.from(b));
  return a < b ? -1 : a > b ? 1 : 0;
}
function set(object, key, value) {
  // An assignment to this name would change the prototype.
  if (key === "__proto__")
    Object.defineProperty(object, key, {
      value,
      enumerable: true,
      configurable: true,
      writable: true,
    });
  else object[key] = value;
}
function sorted(value) {
  if (Array.isArray(value)) return value.map(sorted);
  if (value === null || typeof value !== "object") return value;
  const result = {};
  for (const key of Object.keys(value).sort(order))
    set(result, key, sorted(value[key]));
  return result;
}
/** What JSON.stringify leaves out of an object. */
const missing = (value) =>
  value === undefined ||
  typeof value === "function" ||
  typeof value === "symbol";
/** A value as it comes back from the server. */
function plain(value) {
  if (typeof value === "string" || typeof value === "boolean" || value === null)
    return wellFormed(value);
  return sorted(JSON.parse(encode([value]))[0]);
}
function wellFormed(value) {
  if (typeof value === "string" && !value.isWellFormed()) encode(value);
  return value;
}
/** Whether JSON.stringify only looks at the elements of both. */
function alike(next, base) {
  if (
    next === null ||
    base === null ||
    typeof next !== "object" ||
    typeof base !== "object"
  )
    return false;
  if (typeof next.toJSON === "function") return false;
  if (Array.isArray(next)) return Array.isArray(base);
  if (Array.isArray(base)) return false;
  const prototype = Object.getPrototypeOf(next);
  return prototype === Object.prototype || prototype === null;
}

const same = { value: undefined, change: undefined };
const replaced = (value) => ({ value, change: { "=": value } });
/** The shortest text that is worth a change of its parts. */
const long = 256;

/**
 * Compare a result with the state before it. `change` is what the server has
 * to do, and nothing if both are equal. `value` is the result after JSON, and
 * shares everything that is equal with `base`.
 */
function compare(next, base) {
  if (next === base) return { ...same, value: base };
  if (
    typeof next === "string" &&
    typeof base === "string" &&
    next.length >= long &&
    base.length >= long
  )
    return compareText(next, base);
  if (!alike(next, base)) {
    const value = plain(next);
    return value === base ? { ...same, value: base } : replaced(value);
  }
  return Array.isArray(next)
    ? compareList(next, base)
    : compareObject(next, base);
}
function compareObject(next, base) {
  const changes = {};
  const gone = [];
  const values = new Map();
  let fresh = false;
  let changed = false;
  for (const key of Object.keys(next)) {
    const value = next[key];
    if (missing(value)) continue;
    wellFormed(key);
    if (!Object.hasOwn(base, key)) {
      const own = plain(value);
      set(changes, key, { "=": own });
      values.set(key, own);
      fresh = changed = true;
      continue;
    }
    const part = compare(value, base[key]);
    values.set(key, part.value);
    if (!part.change) continue;
    set(changes, key, part.change);
    changed = true;
  }
  for (const key of Object.keys(base)) if (!values.has(key)) gone.push(key);
  if (!changed && !gone.length) return { ...same, value: base };
  const keys = fresh
    ? [...values.keys()].sort(order)
    : Object.keys(base).filter((key) => values.has(key));
  const value = {};
  for (const key of keys) set(value, key, values.get(key));
  return { value, change: { o: [changes, gone] } };
}
function compareList(next, base) {
  if (next.length === base.length) return compareEach(next, base);
  // Most changes add or remove a few elements at one place.
  const short = Math.min(next.length, base.length);
  let start = 0;
  while (start < short && equal(next[start], base[start])) start++;
  let end = 0;
  while (end < short - start && equal(next.at(-1 - end), base.at(-1 - end)))
    end++;
  const added = Array.from(next.slice(start, next.length - end), (item) =>
    missing(item) ? null : plain(item),
  );
  const removed = base.length - start - end;
  return {
    value: base.slice(0, start).concat(added, base.slice(start + removed)),
    change: { l: [start, removed, added] },
  };
}
function compareEach(next, base) {
  const changes = [];
  let value = base;
  for (let i = 0; i < base.length; i++) {
    const part = compare(missing(next[i]) ? null : next[i], base[i]);
    if (!part.change) continue;
    if (value === base) value = base.slice();
    value[i] = part.value;
    changes.push([i, part.change]);
  }
  return changes.length
    ? { value, change: { a: changes } }
    : { ...same, value: base };
}
function equal(next, base) {
  if (next === base) return true;
  // This is only a place for a change, so a wrong answer costs some bytes.
  if (!alike(next, base)) return false;
  return !compare(next, base).change;
}
function compareText(next, base) {
  wellFormed(next);
  const short = Math.min(next.length, base.length);
  let start = 0;
  while (start < short && next.charCodeAt(start) === base.charCodeAt(start))
    start++;
  if (start === short && next.length === base.length)
    return { ...same, value: base };
  let end = 0;
  while (
    end < short - start &&
    next.charCodeAt(next.length - 1 - end) ===
      base.charCodeAt(base.length - 1 - end)
  )
    end++;
  // The server counts bytes, so no character may lose its half.
  const half = (text, at) =>
    at > 0 && at < text.length && (text.charCodeAt(at) & 0xfc00) === 0xdc00;
  if (half(next, start) || half(base, start)) start--;
  if (half(next, next.length - end) || half(base, base.length - end)) end--;
  const middle = next.slice(start, next.length - end);
  if (middle.length * 2 > next.length) return replaced(next);
  const removed = Buffer.byteLength(base.slice(start, base.length - end));
  return {
    value: next,
    change: { s: [Buffer.byteLength(base.slice(0, start)), removed, middle] },
  };
}

/** Rebuild what a server on the same computer sends for one action. */
function requestOf(step, actions, find) {
  const { method, index, state, scopes } = step;
  if (method !== "reduce") return step;
  const context = { state: {} };
  for (const [scope, place] of Object.entries(scopes))
    set(context.state, scope, find(place));
  // The reducer can put a part of it into the state.
  const action = structuredClone(actions[step.action]);
  return { method, index, action, state: find(state), context };
}

/** From this many characters on, a change is compared with its whole state. The
 * comparison costs as much as one look at the state. */
const heavy = 16 * 1024;

/**
 * Answer each step through `send`, until the time of the chain is over, or its
 * answers have more than `total` bytes. Before that, no state can be too large
 * for the answer to a single call. The next message begins with the first step
 * that has no answer, so that only a first step can be too large.
 *
 * It also ends when checks of scalars in a row took `checks` milliseconds. The
 * server counts how long the ones about one state took, and can have enough.
 */
export function chain(
  { id, values, actions, steps, milliseconds, checks, limit, large, total },
  call,
  send,
) {
  const results = [];
  // The steps whose result still has the numbers of the server.
  const foreign = new Set();
  let sent = 0;
  let over = false;
  let checked = 0;
  // Zero and more is a value of the message, and less is the state after a step.
  const find = (place) => (place < 0 ? results[-1 - place] : values[place]);
  const until = performance.now() + milliseconds;
  const answer = (n, make) => {
    const text = (write) => {
      try {
        return write();
      } catch (error) {
        return encodeError(error, { id, n });
      }
    };
    let single;
    let line = text(() => {
      const { result, ...own } = make();
      single = result;
      const line = encode({ id, n, ...own });
      if (line.length < heavy || !own.change || "=" in own.change) return line;
      // Many small changes can be longer than the state.
      const whole = encode({ id, n, ...own, change: { "=": results[n] } });
      return whole.length < line.length ? whole : line;
    });
    const size = Buffer.byteLength(line);
    sent += size;
    over = size >= limit || sent > total;
    if (over && n) return;
    if (over)
      line = text(() => {
        const value = single && encode({ id, value: single });
        if (size >= limit || (value && Buffer.byteLength(value) >= limit))
          throw new Error(large);
        return line;
      });
    send(line);
  };
  for (const [n, step] of steps.entries()) {
    if (n && (over || checked >= checks || performance.now() > until)) break;
    const whole =
      step.whole && (step.state >= 0 || foreign.has(-1 - step.state));
    if (step.method === "reduce") results[n] = find(step.state);
    if (whole) foreign.add(n);
    answer(n, () => {
      const request = requestOf(step, actions, find);
      const started = performance.now();
      const result = call(request);
      const took = performance.now() - started;
      if (step.method === "validateScalars") {
        checked += took;
        return { value: result, milliseconds: took };
      }
      checked = 0;
      if (step.method !== "reduce") return { value: result };
      const { state, dispatches } = result;
      const some = dispatches.length ? dispatches : undefined;
      foreign.delete(n);
      if (whole || missing(state)) {
        const value = missing(state) ? null : plain(state);
        results[n] = value;
        return { change: { "=": value }, dispatches: some, result };
      }
      const part = compare(state, request.state);
      results[n] = part.value;
      return { change: part.change, dispatches: some, result };
    });
  }
  send(JSON.stringify({ id, end: true }));
}
