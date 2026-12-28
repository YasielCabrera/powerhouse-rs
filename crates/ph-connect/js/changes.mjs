// The changes that a build makes to the source of Connect. Each one has to
// happen. A change that Connect no longer has a place for would otherwise show
// only in the browser, so the build stops and names it.

/** Replaces a text or a pattern that has to occur exactly once. `place` names
 * the file or the page for the error. */
export function once(text, from, to, place) {
  if (text.split(from).length !== 2)
    throw Error(`Unknown source in ${place}: expected ${from} exactly once`);
  return text.replace(from, () => to);
}

/** The names of all changes that a build has to make. */
export function pending(...names) {
  const open = new Set(names);
  return {
    done: (name) => open.delete(name),
    check() {
      if (open.size)
        throw Error(
          "Connect has no place for these changes: " + [...open].join(", "),
        );
    },
  };
}
