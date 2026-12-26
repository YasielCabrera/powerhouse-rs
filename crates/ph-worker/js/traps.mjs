/**
 * The names of `WebAssembly` for the generated code of one instance. A trap,
 * for example after a stack or a memory that is full, runs no panic hook, and
 * the program behind it is broken. So each call into the module tells `abort`.
 */
export function guarded(abort) {
  const guard = (call) =>
    function (...values) {
      try {
        return call.apply(this, values);
      } catch (error) {
        const trapped = error instanceof WebAssembly.RuntimeError;
        if (trapped || error instanceof RangeError) abort(String(error));
        throw error;
      }
    };
  return {
    Module: WebAssembly.Module,
    Instance: function (module, imports) {
      const { exports } = new WebAssembly.Instance(module, imports);
      const entries = Object.entries(exports).map(([name, value]) => [
        name,
        typeof value === "function" ? guard(value) : value,
      ]);
      return { exports: Object.fromEntries(entries) };
    },
  };
}
