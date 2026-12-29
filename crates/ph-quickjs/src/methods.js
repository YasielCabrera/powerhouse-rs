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
  const { spend, search, size, places } = globalThis;
  for (const name of ["spend", "search", "size", "places"])
    delete globalThis[name];
  const texts = methods(String.prototype);
  const lists = methods(Array.prototype);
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

  // A list can have more places than fit into the memory, because an empty one
  // needs none, and the engine walks over all of them without asking for the
  // limit. With a relay, it calls a function for each place, and asks.
  const relay = (list, depth, note) =>
    new Relay(isArray(list) ? [] : {}, {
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
  define(Array.prototype, {
    concat(item) {
      // A list can say that it is one element. The result has it then, and not
      // its relay.
      const whole = [];
      const spread = (list) => {
        if (!isArray(list) || !isHuge(list)) return list;
        const by = relay(list, 0, (name, value) => {
          if (name === spreads && value !== undefined && !value)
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
  function define(prototype, methods) {
    for (const name of Object.keys(methods)) {
      const { length } = prototype[name];
      Object.defineProperty(methods[name], "length", { value: length });
      Object.defineProperty(prototype, name, { value: methods[name] });
    }
  }
})();
