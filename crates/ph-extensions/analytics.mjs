// IAnalyticsStore values keep their AnalyticsPath and Luxon instances in
// the guest. Only the serializable representation crosses the Rust API.
function asPath(value) {
  return value?.toString().replace(/\/+$/, "");
}
const segments = (path) =>
  path
    .toString("/")
    .split("/")
    .filter((part) => part);

/**
 * The listeners of one process, with the rules of TypeScript: a listener gets
 * the changes of its path and of all paths below it, and `*` is any segment.
 */
export class AnalyticsListeners {
  #paths = new Map();
  #watch;
  #run;
  /**
   * `watch(path, on)` learns the first and the last listener of a path, and
   * `run(work)` calls each listener.
   */
  constructor({ watch, run = (work) => work() } = {}) {
    this.#watch = watch;
    this.#run = run;
  }
  subscribe(source, callback) {
    const parts = segments(source);
    const path = "/" + parts.join("/");
    let entry = this.#paths.get(path);
    if (!entry) {
      entry = { path, parts, callbacks: new Set() };
      this.#paths.set(path, entry);
      this.#watch?.(path, true);
    }
    entry.callbacks.add(callback);
    return () => {
      entry.callbacks.delete(callback);
      if (entry.callbacks.size || this.#paths.get(path) !== entry) return;
      this.#paths.delete(path);
      this.#watch?.(path, false);
    };
  }
  clear() {
    this.#paths.clear();
  }
  /** Call every listener, also after one of them failed. Get the errors. */
  notify(sources) {
    const errors = [];
    for (const source of sources) {
      const changed = segments(source);
      const exact = [];
      const wildcard = [];
      for (const { path, parts, callbacks } of this.#paths.values()) {
        const start = changed.slice(0, parts.length);
        if (path === "/" + start.join("/")) {
          if (parts.length || !changed.length) exact.push({ parts, callbacks });
        } else if (
          parts.length <= changed.length &&
          parts.every(
            (part, i) =>
              part === "*" || part.startsWith("*:") || part === changed[i],
          )
        )
          wildcard.push({ callbacks });
      }
      exact.sort((a, b) => a.parts.length - b.parts.length);
      for (const { callbacks } of [...exact, ...wildcard]) {
        for (const callback of callbacks) {
          try {
            this.#run(() => callback(source));
          } catch (error) {
            errors.push(error);
          }
        }
      }
    }
    return errors;
  }
}

/** `origin` gives the name of this process, so that the host does not notify it,
 * too. */
export function analyticsAdapter(
  resource,
  listeners = new AnalyticsListeners(),
  origin,
) {
  async function notifySources(sources) {
    const errors = listeners.notify(sources);
    if (!errors.length) return;
    const { NotificationError } =
      await import("@powerhousedao/analytics-engine-core");
    throw new NotificationError(errors);
  }
  const analyticsStore = Object.freeze({
    async addSeriesValues(inputs) {
      await resource("analytics", "add", {
        origin: origin?.(),
        rows: inputs.map((v) => {
          const meta = v.dimensionMetadata;
          const dimensions = Object.fromEntries(
            Object.entries(v.dimensions ?? {}).map(([key, entry]) => [
              key,
              { path: asPath(entry) },
            ]),
          );
          const fn = v.fn ?? "Single";
          return {
            source: asPath(v.source),
            start: v.start.toUTC().toISO(),
            end: v.end?.toUTC().toISO() ?? null,
            metric: v.metric,
            value: v.value,
            unit: v.unit ?? null,
            fn:
              fn.toLowerCase() === "single"
                ? "Single"
                : fn.toLowerCase() === "dssvest"
                  ? "DssVest"
                  : fn,
            params: v.params ?? null,
            dimensions,
            // It names a path, which any row can have.
            label: meta?.path && {
              path: asPath(meta.path),
              label: meta.label ?? "",
              description: meta.description ?? "",
              icon: meta.icon ?? "",
            },
          };
        }),
      });
      await notifySources(inputs.map((v) => v.source));
    },
    addSeriesValue(input) {
      return analyticsStore.addSeriesValues([input]);
    },
    async clearSeriesBySource(source, cleanUpDimensions = false) {
      const count = await resource("analytics", "clear", {
        origin: origin?.(),
        source: asPath(source),
        cleanUpDimensions,
      });
      await notifySources([source]);
      return count;
    },
    clearEmptyAnalyticsDimensions: () =>
      resource("analytics", "clearEmpty", null),
    getDimensions: () => resource("analytics", "dimensions", null),
    async getMatchingSeries(q) {
      const [{ AnalyticsPath }, { DateTime }] = await Promise.all([
        import("@powerhousedao/analytics-engine-core"),
        import("luxon"),
      ]);
      const data = await resource("analytics", "matching", {
        metrics: q.metrics,
        end: q.end?.toUTC().toISO(),
        currency: asPath(q.currency),
        select: Object.fromEntries(
          Object.entries(q.select ?? {}).map(([key, list]) => [
            key,
            list.map(asPath),
          ]),
        ),
      });
      return data.map((row) => ({
        ...row,
        source: AnalyticsPath.fromString(row.source),
        start: DateTime.fromISO(row.start, { zone: "utc" }),
        end: row.end ? DateTime.fromISO(row.end, { zone: "utc" }) : null,
        dimensions: Object.fromEntries(
          Object.entries(row.dimensions).map(([key, dim]) => [
            key,
            { ...dim, path: AnalyticsPath.fromString(dim.path) },
          ]),
        ),
      }));
    },
    subscribeToSource: (source, callback) =>
      listeners.subscribe(source, callback),
  });

  return analyticsStore;
}
