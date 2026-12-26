// A model that uses something that QuickJS does not have must fail its job. As
// an error of the reducer it would be stored, and Node would do the same action.
let found;

export function missing(what) {
  found ??= `The model needs Node, because it uses ${what}. QuickJS does not have it`;
  throw new Error(found);
}
/** What was missing since the last question, also if the model caught it. */
export function taken() {
  const what = found;
  found = undefined;
  return what;
}
/** A module as one object, for `import crypto from` and for `require`. */
export const guarded = (module, name) =>
  new Proxy(module, {
    get(target, key) {
      const asked = typeof key === "symbol" || key in target;
      // Code that loads modules asks for these two.
      if (asked || key === "default" || key === "__esModule")
        return target[key];
      missing(`${key} of ${name}`);
    },
  });
