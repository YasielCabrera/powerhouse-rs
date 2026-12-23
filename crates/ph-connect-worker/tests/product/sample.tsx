// What a package can add to Connect: an editor with the standard toolbar and
// the analytics hooks, and a small plugin that brings its own page.
import {
  AnalyticsPath,
  AnalyticsGranularity,
} from "@powerhousedao/analytics-engine-core";
import { registerConnectRoutes } from "@powerhousedao/connect-core/router";
import { DocumentToolbar } from "@powerhousedao/design-system/connect";
import { useSelectedDocumentOfType } from "@powerhousedao/reactor-browser";
import {
  AnalyticsProvider,
  createAnalyticsStore,
  useAddSeriesValue,
  useAnalyticsQuery,
} from "@powerhousedao/reactor-browser/analytics";
import { PGlite } from "@electric-sql/pglite";
import { createRoute } from "@tanstack/react-router";
import { DateTime } from "luxon";
import { useState } from "react";
import { Checklist } from "../../../../examples/field-notes/app.tsx";

const source = AnalyticsPath.fromString("lab/sprint");
const query = {
  start: DateTime.utc(2020, 1, 1),
  end: DateTime.utc(2040, 1, 1),
  granularity: AnalyticsGranularity.Total,
  metrics: ["Reviews"],
  select: { sprint: [source] },
  lod: { sprint: 2 },
};
const sources = [source];

// Connect gives a page no analytics store. A package opens one, in TypeScript
// too, and the hooks find it here.
function open() {
  window.powerhouse ??= {};
  window.powerhouse.analytics ??= createAnalyticsStore({
    pgLite: new PGlite("memory://"),
  });
}

function Reviews() {
  const { data, error } = useAnalyticsQuery(query, { sources });
  const { mutate } = useAddSeriesValue();
  const [row] = data?.at(0)?.rows ?? [];
  const add = () =>
    mutate({
      source,
      start: DateTime.utc(2026, 1, 1),
      metric: "Reviews",
      value: 2,
      unit: null,
      dimensions: { sprint: source },
    });
  return (
    <p>
      <output aria-label="Reviews">
        {error?.message ?? (data ? String(row?.value ?? 0) : "")}
      </output>
      <button onClick={add}>Add a review</button>
    </p>
  );
}

function SprintWithToolbar() {
  const [doc] = useSelectedDocumentOfType("lab/sprint");
  const [analytics, show] = useState(false);
  return (
    <>
      <DocumentToolbar document={doc} />
      <button
        onClick={() => {
          open();
          show(true);
        }}
      >
        Show reviews
      </button>
      {analytics && (
        <AnalyticsProvider>
          <Reviews />
        </AnalyticsProvider>
      )}
      <Checklist />
    </>
  );
}

export const withToolbar = (editor) => ({
  ...editor,
  Component: SprintWithToolbar,
});

registerConnectRoutes(({ settingsRoute }) => [
  createRoute({
    getParentRoute: () => settingsRoute,
    path: "sample",
    staticData: { settings: { label: "Sample plugin", order: 50 } },
    component: () => <h2>Settings of the sample plugin</h2>,
  }),
]);
