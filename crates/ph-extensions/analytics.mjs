// IAnalyticsStore values keep their AnalyticsPath and Luxon instances in
// the guest. Only the serializable representation crosses the Rust API.
export function analyticsAdapter(resource) {
  const listeners = new Set();
  function asPath(value) {
    return value?.toString().replace(/\/+$/, "");
  }
  function notifySources(sources) {
    for (const { source, callback } of listeners) {
      for (const changed of sources) {
        if (
          asPath(changed) === source ||
          asPath(changed)?.startsWith(source + "/")
        )
          callback(changed);
      }
    }
  }
  const analyticsStore = Object.freeze({
    async addSeriesValues(inputs) {
      await resource(
        "analytics",
        "add",
        inputs.map((v) => {
          const meta = v.dimensionMetadata ?? {};
          const dimensions = Object.fromEntries(
            Object.entries(v.dimensions ?? {}).map(([key, entry]) => {
              const path = asPath(entry);
              return [
                key,
                {
                  ...(asPath(meta.path) === path
                    ? {
                        label: meta.label ?? "",
                        description: meta.description ?? "",
                        icon: meta.icon ?? "",
                      }
                    : {}),
                  path,
                },
              ];
            }),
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
          };
        }),
      );
      notifySources(inputs.map((v) => v.source));
    },
    addSeriesValue(input) {
      return analyticsStore.addSeriesValues([input]);
    },
    async clearSeriesBySource(source) {
      const count = await resource("analytics", "clear", asPath(source));
      notifySources([source]);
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
    subscribeToSource(source, callback) {
      const record = { source: asPath(source), callback };
      listeners.add(record);
      return () => listeners.delete(record);
    },
  });

  return analyticsStore;
}
