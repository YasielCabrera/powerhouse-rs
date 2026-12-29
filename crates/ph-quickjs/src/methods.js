// The engine asks for the limit of a call between functions, and not inside of
// one. So the methods here need a time that grows with their texts, and not
// with the product of them, or ask themselves. They give the results of the
// engine, and it still does all the work on short texts.
(() => {
  "use strict";
  // A package can change each global. So everything here is from the start, and
  // nothing uses an iterator.
  const { apply } = Reflect;
  const { max, min, trunc } = Math;
  const { isArray } = Array;
  const { match, replace: replaces, split: splits } = Symbol;
  const Relay = Proxy;
  const Pattern = RegExp;
  const Texts = Set;
  const Twins = WeakMap;
  const Wrong = TypeError;
  const TooDeep = RangeError;
  const { defineProperty, getOwnPropertyDescriptor, getPrototypeOf, hasOwn } =
    Object;
  const { ownKeys } = Reflect;
  const { spend, search, size, places, proxied, kind, timed } = globalThis;
  const { nextName, isDeep, indent } = globalThis;
  for (const name of "spend search size places proxied kind timed nextName isDeep indent".split(
    " ",
  ))
    delete globalThis[name];
  const texts = methods(String.prototype);
  const lists = methods(Array.prototype);
  const sets = methods(Set.prototype);
  const iterators = methods(Iterator.prototype);
  const twinned = methods(WeakMap.prototype);
  const { stringify } = JSON;
  const patterns = Object.getOwnPropertyDescriptors(RegExp.prototype);
  const replacePattern = patterns[replaces].value;
  const sourceOf = patterns.source.get;
  function methods(prototype) {
    const all = Object.getOwnPropertyDescriptors(prototype);
    return Object.fromEntries(
      Object.entries(all).map(([name, { value }]) => [name, value]),
    );
  }

  /** The most units of a text that one search reads, if the part is shorter. */
  const WINDOW = 65536;
  const cut = (text, from, to) => apply(texts.slice, text, [from, to]);

  /** Whether the engine may search itself. It can compare the whole part at
   * each place of the text. */
  const cheap = (text, part) => {
    const work = text.length * part.length;
    if (work > WINDOW) spend();
    return part.length <= 64 || work <= 1048576;
  };
  /** The first place of the part, not before `from`. The windows grow, so many
   * short ways through one text cost no more than a long one. */
  const find = (text, part, from) => {
    let size = part.length;
    for (let at = from; at <= text.length - part.length;) {
      const window = cut(text, at, at + size + part.length - 1);
      const found = search(window, part, false);
      if (found >= 0) return at + found;
      at += size;
      size = max(part.length, min(size * 2, WINDOW));
    }
    return -1;
  };
  /** The last place of the part, not after `from`. */
  const findLast = (text, part, from) => {
    let size = part.length;
    for (let end = from + part.length; end >= part.length;) {
      const start = max(0, end - size - part.length + 1);
      const found = search(cut(text, start, end), part, true);
      if (found >= 0) return start + found;
      end -= size;
      size = max(part.length, min(size * 2, WINDOW));
    }
    return -1;
  };

  const isObject = (value) =>
    (typeof value === "object" && value !== null) ||
    typeof value === "function";
  /** What the standard calls IsRegExp. It reads one property. */
  const RegExpPrototype = RegExp.prototype;
  const isPattern = (value) => {
    const own = value[match];
    if (own !== undefined) return !!own;
    try {
      apply(sourceOf, value, []);
      return value !== RegExpPrototype;
    } catch {
      return false;
    }
  };
  const place = (position, text) =>
    min(max(trunc(position) || 0, 0), text.length);

  /** The text of a replacement, with its marks such as `$&`. */
  const insert = (by, part, text, at) => {
    let result = "";
    let end = 0;
    let from = 0;
    for (;;) {
      const mark = apply(texts.indexOf, by, ["$", from]);
      if (mark < 0) return result + cut(by, end);
      const own = {
        __proto__: null,
        $: "$",
        "&": part,
        "`": () => cut(text, 0, at),
        "'": () => cut(text, at + part.length),
      }[by[mark + 1]];
      from = mark + 1;
      if (own === undefined) continue;
      result += cut(by, end, mark) + (typeof own === "string" ? own : own());
      end = from = mark + 2;
    }
  };
  const change = (text, part, by, all) => {
    let at = find(text, part, 0);
    if (at < 0) return text;
    let result = "";
    let end = 0;
    do {
      const next =
        typeof by === "function"
          ? `${by(part, at, text)}`
          : insert(by, part, text, at);
      result += cut(text, end, at) + next;
      end = at + part.length;
    } while (all && (at = find(text, part, end)) >= 0);
    return result + cut(text, end);
  };
  const replace = (own, self, part, by, all) => {
    if (typeof self === "string" && typeof part === "string")
      if (cheap(self, part)) return apply(own, self, [part, by]);
    if (self == null) return apply(own, self, [part, by]);
    if (isObject(part)) {
      if (all && isPattern(part)) {
        let { flags } = part;
        if (flags != null) flags = `${flags}`;
        // The engine has the error for this.
        if (flags == null || !apply(texts.includes, flags, ["g"]))
          return apply(own, "", [{ [match]: true, flags }]);
      }
      const protocol = part[replaces];
      if (protocol != null) return apply(protocol, part, [self, by]);
    }
    const text = `${self}`;
    part = `${part}`;
    if (typeof by !== "function") by = `${by}`;
    if (cheap(text, part)) return apply(own, text, [part, by]);
    return change(text, part, by, all);
  };

  // Marks such as accents have an order. The engine sorts a long run of them
  // in a time that grows with the square of its length.
  const RUN = Object.defineProperties(/[\p{M}\uff9e\uff9f]+/gu, {
    exec: { value: patterns.exec.value },
    flags: { value: "gu" },
  });
  const decomposed = (text, form) => apply(texts.normalize, text, [form]);
  const ordered = (text, form) => {
    if (text.length <= 4096) return text;
    spend();
    return apply(replacePattern, RUN, [
      text,
      (run) => (run.length <= 256 ? run : sorted(run, form)),
    ]);
  };
  /** Do this with each character, also one of two units. */
  const eachChar = (text, work) => {
    for (let at = 0; at < text.length;) {
      const size = apply(texts.codePointAt, text, [at]) > 0xffff ? 2 : 1;
      work(cut(text, at, (at += size)));
    }
  };
  const sorted = (run, form) => {
    /** Whether the engine moves the second mark before the first one. */
    const moves = (one, two) => decomposed(one + two, form) !== one + two;
    const compare = (one, two) =>
      moves(one, two) ? 1 : moves(two, one) ? -1 : 0;
    const parts = { __proto__: null };
    const ranks = { __proto__: null };
    const marks = [];
    eachChar(run, (char) => {
      if (parts[char] !== undefined) return;
      parts[char] = decomposed(char, form);
      // The first mark here has the highest class, and the second the lowest.
      eachChar(parts[char], (mark) => {
        if (ranks[mark] !== undefined) return;
        if (!moves("\u0345", mark) && !moves(mark, "\u0334")) return;
        ranks[mark] = 0;
        marks[marks.length] = mark;
      });
    });
    apply(lists.sort, marks, [compare]);
    const classes = [];
    for (let at = 0; at < marks.length; at++) {
      if (at === 0 || compare(marks[at - 1], marks[at]) !== 0)
        classes[classes.length] = "";
      ranks[marks[at]] = classes.length - 1;
    }
    let result = "";
    const flush = () => {
      for (let rank = 0; rank < classes.length; rank++) {
        result += classes[rank];
        classes[rank] = "";
      }
    };
    eachChar(run, (char) =>
      eachChar(parts[char], (mark) => {
        const rank = ranks[mark];
        if (rank !== undefined) classes[rank] += mark;
        else {
          flush();
          result += mark;
        }
      }),
    );
    flush();
    return result;
  };

  define(String.prototype, {
    includes(part, position) {
      if (typeof this === "string" && typeof part === "string")
        if (cheap(this, part))
          return apply(texts.includes, this, [part, position]);
      if (this == null) return apply(texts.includes, this, [part]);
      const text = `${this}`;
      // The engine has the error for this.
      if (isObject(part) && isPattern(part))
        return apply(texts.includes, "", [{ [match]: true }]);
      part = `${part}`;
      const from = place(position, text);
      if (cheap(text, part)) return apply(texts.includes, text, [part, from]);
      return find(text, part, from) >= 0;
    },
    indexOf(part, position) {
      if (typeof this === "string" && typeof part === "string")
        if (cheap(this, part))
          return apply(texts.indexOf, this, [part, position]);
      if (this == null) return apply(texts.indexOf, this, [part]);
      const text = `${this}`;
      part = `${part}`;
      const from = place(position, text);
      if (cheap(text, part)) return apply(texts.indexOf, text, [part, from]);
      return find(text, part, from);
    },
    lastIndexOf(part, position) {
      if (typeof this === "string" && typeof part === "string")
        if (cheap(this, part))
          return apply(texts.lastIndexOf, this, [part, position]);
      if (this == null) return apply(texts.lastIndexOf, this, [part]);
      const text = `${this}`;
      part = `${part}`;
      const last = trunc(position);
      if (cheap(text, part))
        return apply(texts.lastIndexOf, text, [part, last]);
      const end = text.length - part.length;
      return end < 0
        ? -1
        : findLast(text, part, last < end ? max(last, 0) : end);
    },
    split(separator, limit) {
      if (typeof this === "string" && typeof separator === "string")
        if (cheap(this, separator))
          return apply(texts.split, this, [separator, limit]);
      if (this == null || separator === undefined)
        return apply(texts.split, this, [separator, limit]);
      if (isObject(separator)) {
        const protocol = separator[splits];
        if (protocol != null) return apply(protocol, separator, [this, limit]);
      }
      const text = `${this}`;
      const most = limit === undefined ? 4294967295 : trunc(limit) >>> 0;
      const part = `${separator}`;
      if (cheap(text, part)) return apply(texts.split, text, [part, most]);
      const pieces = [];
      let end = 0;
      while (pieces.length < most) {
        const at = find(text, part, end);
        pieces[pieces.length] = at < 0 ? cut(text, end) : cut(text, end, at);
        if (at < 0) break;
        end = at + part.length;
      }
      return pieces;
    },
    replace(pattern, replacement) {
      return replace(texts.replace, this, pattern, replacement, false);
    },
    replaceAll(pattern, replacement) {
      return replace(texts.replaceAll, this, pattern, replacement, true);
    },
    normalize(form) {
      if (this == null || (typeof this === "string" && this.length <= 4096))
        return apply(texts.normalize, this, [form]);
      const text = `${this}`;
      const name = form === undefined ? "NFC" : `${form}`;
      const known = name === "NFC" || name === "NFD";
      if (!known && name !== "NFKC" && name !== "NFKD")
        return apply(texts.normalize, text, [name]);
      const marks = ordered(text, known ? "NFD" : "NFKD");
      return apply(texts.normalize, marks, [name]);
    },
    localeCompare(other) {
      if (this == null) return apply(texts.localeCompare, this, [other]);
      const text = `${this}`;
      other = ordered(`${other}`, "NFD");
      return apply(texts.localeCompare, ordered(text, "NFD"), [other]);
    },
  });

  // Each call of the next ones reads a long text or list and makes nothing new,
  // and the engine asks after many calls.
  const watch = (prototype, names) => {
    for (const name of names) {
      const own = prototype[name];
      define(prototype, {
        [name](item) {
          if (typeof this !== "string" || this.length > 4096) spend();
          return apply(own, this, arguments);
        },
      });
    }
  };
  watch(
    String.prototype,
    "startsWith endsWith isWellFormed toWellFormed trim trimStart trimEnd".split(
      " ",
    ),
  );
  watch(
    Object.getPrototypeOf(Uint8Array.prototype),
    "copyWithin fill includes indexOf lastIndexOf reverse set sort".split(" "),
  );

  /** A proxy without its object has an error only once the engine reads it. */
  const isList = (value) => {
    try {
      return isArray(value);
    } catch {
      return false;
    }
  };
  // A list can have more places than fit into the memory, because an empty one
  // needs none, and the engine walks over all of them without asking for the
  // limit. With a relay, it calls a function for each place, and asks.
  const relay = (list, depth, note) =>
    new Relay(isList(list) ? [] : {}, {
      __proto__: null,
      has: (_, name) => name in list,
      get(_, name) {
        const value = list[name];
        if (note) note(name, value);
        return depth > 0 && isArray(value) ? relay(value, depth - 1) : value;
      },
      set(_, name, value) {
        list[name] = value;
        return true;
      },
      deleteProperty(_, name) {
        delete list[name];
        return true;
      },
    });
  /** `size` is -1 if only a property of the object can tell it. */
  const isHuge = (list) => {
    const length = size(list);
    if (length > 4096) spend();
    return length < 0 || length > places;
  };
  /** Whether a list in this one is so long, up to a depth. */
  const hasHuge = (list, depth) => {
    if (depth > 0)
      for (let at = 0; at < list.length; at++) {
        const item = list[at];
        if (isArray(item) && (isHuge(item) || hasHuge(item, depth - 1)))
          return true;
      }
    return false;
  };
  const walk = (own, list, args, depth) => {
    const by = relay(list, depth);
    const result = apply(own, by, args);
    return result === by ? list : result;
  };
  for (const name of "copyWithin fill includes indexOf join lastIndexOf reverse shift slice sort splice toLocaleString unshift".split(
    " ",
  )) {
    const own = lists[name];
    define(Array.prototype, {
      [name](item) {
        return isObject(this) && isHuge(this)
          ? walk(own, this, arguments, 0)
          : apply(own, this, arguments);
      },
    });
  }
  const spreads = Symbol.isConcatSpreadable;
  const concats = (list) =>
    isList(list) ? isHuge(list) : proxied(list) || spreads in list;
  define(Array.prototype, {
    concat(item) {
      // A list can say that it is one element, and another object that it is a
      // list. The result has an element itself, and not its relay.
      const whole = [];
      const spread = (list) => {
        if (!isObject(list) || !concats(list)) return list;
        const by = relay(list, 0, (name, value) => {
          if (
            name === spreads &&
            !(value === undefined ? isArray(list) : value)
          )
            whole[whole.length] = { by, list };
        });
        return by;
      };
      const args = [];
      for (let at = 0; at < arguments.length; at++)
        args[at] = spread(arguments[at]);
      const result = apply(lists.concat, spread(this), args);
      for (let n = 0; n < whole.length; n++)
        for (let at = 0; at < result.length; at++)
          if (result[at] === whole[n].by) result[at] = whole[n].list;
      return result;
    },
    flat() {
      const depth = arguments[0];
      if (!isObject(this)) return apply(lists.flat, this, arguments);
      const huge = isHuge(this);
      if (isObject(depth))
        return huge
          ? walk(lists.flat, this, arguments, 0)
          : apply(lists.flat, this, arguments);
      const levels = depth === undefined ? 1 : trunc(depth) || 0;
      return huge || hasHuge(this, levels)
        ? walk(lists.flat, this, arguments, levels)
        : apply(lists.flat, this, arguments);
    },
    flatMap(work) {
      const list = this;
      if (!isObject(list) || typeof work !== "function")
        return apply(lists.flatMap, list, arguments);
      const result = function (item, at) {
        const made = apply(work, this, [item, at, list]);
        return isArray(made) && isHuge(made) ? relay(made, 0) : made;
      };
      const args = [result, arguments[1]];
      return isHuge(list)
        ? walk(lists.flatMap, list, args, 0)
        : apply(lists.flatMap, list, args);
    },
  });
  // The engine takes the steps of its own iterators without asking. With a relay
  // each one is a call. `keys` is a method that gives another iterator.
  const called = (object, keys) =>
    isObject(object)
      ? new Relay(
          {},
          {
            __proto__: null,
            get(_, name) {
              const value = object[name];
              if (typeof value !== "function") return value;
              return function () {
                const result = apply(value, object, arguments);
                return name === keys ? called(result) : result;
              };
            },
          },
        )
      : object;
  define(Iterator.prototype, {
    // The engine never frees the objects that it drops from its own iterators,
    // and cannot close then.
    drop(count) {
      return apply(iterators.drop, called(this), arguments);
    },
    includes(item) {
      return apply(iterators.includes, called(this), arguments);
    },
    join(separator) {
      return apply(iterators.join, called(this), arguments);
    },
  });
  const SET = kind(new Texts());
  const { prototype: setPrototype } = Set;
  /** Whether the engine takes the steps of its own iterator for this one. */
  const isPlainSet = (set) =>
    isObject(set) &&
    kind(set) === SET &&
    getPrototypeOf(set) === setPrototype &&
    !hasOwn(set, "keys") &&
    getOwnPropertyDescriptor(setPrototype, "keys")?.value === sets.keys;
  for (const name of "difference intersection isDisjointFrom isSupersetOf symmetricDifference union".split(
    " ",
  ))
    define(Set.prototype, {
      [name](other) {
        const own = isPlainSet(other);
        if (own) spend();
        return apply(sets[name], this, [own ? other : called(other, "keys")]);
      },
    });

  const Digits = BigInt;
  const digits = new Relay(Digits, {
    __proto__: null,
    apply(own, self, args) {
      const text = args[0];
      if (typeof text === "string" && text.length > 4096) spend();
      return apply(own, self, args);
    },
  });
  Object.defineProperty(Digits.prototype, "constructor", { value: digits });
  Object.defineProperty(globalThis, "BigInt", { value: digits });

  // For JSON with a list of names, the engine compares each name with all others,
  // and looks for each one in each object. So a long list has each name once
  // here, and with many of them this code writes the lists and objects.
  const NUMBER = kind(Object(0));
  const TEXT = kind(Object(""));
  /** The objects that JSON has as one value. */
  const single = { __proto__: null, [NUMBER]: true, [TEXT]: true };
  for (const value of [Object(true), Object(0n), JSON.rawJSON("0")])
    single[kind(value)] = true;
  const LONGEST = Number.MAX_SAFE_INTEGER;
  const lengthOf = (list) => min(max(trunc(list.length) || 0, 0), LONGEST);
  const namesOf = (list) => {
    const names = [];
    const known = new Texts();
    const length = lengthOf(list);
    for (let at = 0; at < length; at++) {
      let name = list[at];
      if (isObject(name)) {
        const type = kind(name);
        if (type !== NUMBER && type !== TEXT) continue;
        name = `${name}`;
      } else if (typeof name === "number") name = `${name}`;
      else if (typeof name !== "string") continue;
      if (name.length > 4096) spend();
      if (apply(sets.has, known, [name])) continue;
      apply(sets.add, known, [name]);
      names[names.length] = name;
    }
    return names;
  };
  /** The most names that the engine gets. */
  const NAMES = 128;
  /** The engine writes this value as it is, without a look for `toJSON`. */
  const written = (value) => apply(stringify, JSON, [0, () => value]);
  /** The most lists and objects in each other. The stack of the engine has
   * space for more on each system, but not for the same number. */
  const LEVELS = 500;
  const tooDeep = () => new TooDeep("Maximum call stack size exceeded");
  /** What the engine writes for one level of this indent. */
  const gapOf = (space) => {
    // Only the root of a value has its `toJSON` before this function.
    const lists = (key) => (key === "" ? [0] : 0);
    const sample = apply(stringify, JSON, [0, lists, space]);
    return cut(sample, 2, max(sample.length - 3, 2));
  };
  const writeWith = (root, names, space) => {
    const gap = gapOf(space);
    const colon = gap === "" ? ":" : ": ";
    const open = new Texts();
    let result = "";
    /** The list or object that is open, with the one around it in `up`. */
    let level = null;
    const read = (holder, key) => {
      const value = holder[key];
      if (!isObject(value) && typeof value !== "bigint") return value;
      const { toJSON } = value;
      return typeof toJSON === "function" ? apply(toJSON, value, [key]) : value;
    };
    const opens = (value) =>
      isObject(value) && typeof value !== "function" && !single[kind(value)];
    const enter = (value) => {
      const depth = level === null ? 1 : level.depth + 1;
      if (depth > LEVELS) throw tooDeep();
      if (apply(sets.has, open, [value])) throw new Wrong("circular reference");
      apply(sets.add, open, [value]);
      const outer = level === null ? "" : level.inner;
      const list = isArray(value);
      const length = list ? lengthOf(value) : names.length;
      const inner = outer + gap;
      const up = level;
      level = {
        up,
        depth,
        value,
        list,
        length,
        outer,
        inner,
        at: 0,
        some: false,
      };
      result += list ? "[" : "{";
    };
    const first = read({ __proto__: null, "": root }, "");
    if (!opens(first)) return written(first);
    enter(first);
    while (level !== null) {
      const { value, list } = level;
      // Most objects have few of the names.
      const at = list ? level.at : nextName(value, names, level.at);
      if (at >= level.length) {
        apply(sets.delete, open, [value]);
        if (level.some && gap !== "") result += `\n${level.outer}`;
        result += list ? "]" : "}";
        level = level.up;
        continue;
      }
      level.at = at + 1;
      const name = list ? `${at}` : names[at];
      const item = read(value, name);
      const more = opens(item);
      const text = more ? "" : written(item);
      if (text === undefined && !list) continue;
      if (level.some) result += ",";
      level.some = true;
      if (gap !== "") result += `\n${level.inner}`;
      if (!list) result += written(name) + colon;
      if (more) enter(item);
      else result += text === undefined ? "null" : text;
    }
    return result;
  };
  /** The engine reads the indent once, and after the names. */
  const spaceOf = (space) => {
    const type = kind(space);
    if (type === NUMBER) return trunc(space);
    return type === TEXT ? `${space}` : undefined;
  };
  define(JSON, {
    stringify(value, by, space) {
      if (by !== undefined && isArray(by)) {
        const length = size(by);
        if (length < 0 || length > NAMES || isObject(space)) by = namesOf(by);
      }
      if (isObject(space)) space = spaceOf(space);
      if (by !== undefined && isArray(by) && size(by) > NAMES)
        return writeWith(value, by, space);
      const text = apply(stringify, JSON, [value, by]);
      if (text === undefined) return text;
      if (typeof value === "string" && by === undefined) return text;
      // Each level has two units at least.
      if (text.length > 2 * LEVELS)
        for (let at = 0; at < text.length; at += WINDOW)
          if (isDeep(cut(text, at, at + WINDOW), at === 0, LEVELS))
            throw tooDeep();
      // With an indent, a deep value can be too large for the memory. So it
      // comes after the look at the depth.
      const gap = space === undefined ? "" : gapOf(space);
      if (gap === "") return text;
      let result = "";
      for (let at = 0; at < text.length; at += WINDOW)
        result += indent(cut(text, at, at + WINDOW), at === 0, gap);
      return result;
    },
  });

  // The engine never frees another value than a number here, and cannot close
  // then. It reads the number for each error.
  let stackTraceLimit = Error.stackTraceLimit;
  const limits = getOwnPropertyDescriptor(Error, "stackTraceLimit");
  const setLimit = limits.set;
  const limited = {
    get stackTraceLimit() {
      return this == null ? apply(limits.get, this, []) : stackTraceLimit;
    },
    set stackTraceLimit(value) {
      const none = isObject(value) || typeof value === "symbol";
      apply(setLimit, this, [none || typeof value === "bigint" ? 0 : +value]);
      stackTraceLimit = value;
    },
  };
  const { get, set } = getOwnPropertyDescriptor(limited, "stackTraceLimit");
  defineProperty(Error, "stackTraceLimit", { __proto__: null, get, set });

  // The engine asks after 10,000 steps of a regular expression, and a back
  // reference compares a long text in one step. So for a long text, an expression
  // with one has a twin with more steps, which are empty groups on both sides:
  // the engine reads what is behind `(?<=` from the end.
  const FAR = 16384;
  const twins = new Twins();
  const flagOf =
    "hasIndices global ignoreCase multiline dotAll unicode unicodeSets sticky";
  const flagsOf = (pattern) => {
    let flags = "";
    const names = apply(texts.split, flagOf, [" "]);
    for (let at = 0; at < names.length; at++)
      if (apply(patterns[names[at]].get, pattern, [])) flags += "dgimsuvy"[at];
    return flags;
  };
  /** The source, and where its back references begin and end. */
  const readPattern = (pattern) => {
    const source = apply(sourceOf, pattern, []);
    const flags = flagsOf(pattern);
    const has = (flag) => apply(texts.indexOf, flags, [flag]) >= 0;
    let slow = has("i");
    const nested = has("v");
    const found = [];
    let groups = 0;
    let named = false;
    for (let at = 0, depth = 0; at < source.length; at++) {
      const char = source[at];
      const next = source[at + 1];
      if (char === "\\") {
        let end = at + 2;
        if (depth === 0 && next >= "1" && next <= "9") {
          while (source[end] >= "0" && source[end] <= "9") end++;
          const group = +cut(source, at + 1, end);
          found[found.length] = { at, end, group };
        } else if (depth === 0 && next === "k") {
          end = apply(texts.indexOf, source, [">", at]) + 1 || end;
          found[found.length] = { at, end, group: 0 };
        }
        at++;
      } else if (char === "[") depth = nested ? depth + 1 : 1;
      else if (char === "]") depth = max(depth - 1, 0);
      else if (char === "(" && depth === 0) {
        const flag = next === "?" ? source[at + 2] : "";
        const name =
          flag === "<" && source[at + 3] !== "=" && source[at + 3] !== "!";
        if (name) named = true;
        if (name || flag === "") groups++;
        // Such as `(?i:`, for a part of the expression.
        if (flag === "i" || flag === "m" || flag === "s") slow = true;
      }
    }
    // Without such a group, these are other characters.
    const marks = [];
    for (let at = 0; at < found.length; at++) {
      const { group } = found[at];
      if (group === 0 ? named : group <= groups)
        marks[marks.length] = found[at];
    }
    const moves = has("g") || has("y");
    return { source, flags, slow, marks, moves, steps: 0, twin: null };
  };
  const twinOf = (pattern, length, always) => {
    let own = apply(twinned.get, twins, [pattern]);
    if (own === undefined) {
      own = readPattern(pattern);
      apply(twinned.set, twins, [pattern, own]);
    }
    if (own.marks.length === 0 && !always) return null;
    // Without the difference of `A` and `a`, a comparison is much faster.
    const part = own.slow ? 32768 : 131072;
    let steps = 1;
    if (own.marks.length > 0) while (steps * part < length) steps *= 2;
    if (own.steps !== steps) {
      let source = "";
      let end = 0;
      // The search forgets the steps of a part that must not match.
      const more = `(?!(?:){${steps}}[])`;
      for (let n = 0; n < own.marks.length; n++) {
        const { at, end: next } = own.marks[n];
        const mark = cut(own.source, at, next);
        source += `${cut(own.source, end, at)}(?:${more}${mark}${more})`;
        end = next;
      }
      own.steps = steps;
      try {
        own.twin = new Pattern(source + cut(own.source, end), own.flags);
        defineProperty(own.twin, "exec", { __proto__: null, value: exec });
      } catch {
        own.twin = null;
      }
    }
    return own.twin === null ? null : own;
  };
  const PATTERN = kind(RUN);
  const { value: exec } = patterns.exec;
  // A host without a clock counts these steps already.
  if (timed) {
    define(RegExp.prototype, {
      exec(text) {
        if (typeof text === "string" && text.length <= FAR)
          return apply(exec, this, arguments);
        if (!isObject(this) || kind(this) !== PATTERN)
          return apply(exec, this, arguments);
        // A template copies the text, and a search for all matches comes back here
        // for each one.
        if (typeof text !== "string") text = `${text}`;
        const own = text.length > FAR ? twinOf(this, text.length, false) : null;
        if (own === null) return apply(exec, this, [text]);
        const { twin } = own;
        twin.lastIndex = this.lastIndex;
        const result = apply(exec, twin, [text]);
        if (own.moves) this.lastIndex = twin.lastIndex;
        return result;
      },
      compile(pattern, flags) {
        try {
          return apply(patterns.compile.value, this, arguments);
        } finally {
          // The text of the new pattern can run code that uses the old one.
          if (isObject(this)) apply(twinned.delete, twins, [this]);
        }
      },
    });
    // To delete all matches, the engine keeps none of them, but only for a pattern
    // with its own `exec`. A twin has that one.
    const { prototype } = RegExp;
    const ours = prototype.exec;
    const isPlain = (pattern) =>
      kind(pattern) === PATTERN &&
      getPrototypeOf(pattern) === prototype &&
      ownKeys(pattern).length === 1 &&
      pattern.exec === ours &&
      pattern.constructor === Pattern;
    const replacing = {
      [replaces](text, by) {
        if (by !== "" || !isObject(this))
          return apply(replacePattern, this, [text, by]);
        if (typeof text !== "string") text = `${text}`;
        const own =
          text.length > 4096 && isPlain(this)
            ? twinOf(this, text.length, true)
            : null;
        if (own === null) return apply(replacePattern, this, [text, by]);
        const { twin } = own;
        twin.lastIndex = this.lastIndex;
        const result = apply(replacePattern, twin, [text, by]);
        if (own.moves) this.lastIndex = twin.lastIndex;
        return result;
      },
    }[replaces];
    defineProperty(prototype, replaces, { value: replacing });
  }
  function define(prototype, methods) {
    for (const name of Object.keys(methods)) {
      const { length } = prototype[name];
      Object.defineProperty(methods[name], "length", { value: length });
      Object.defineProperty(prototype, name, { value: methods[name] });
    }
  }
})();
