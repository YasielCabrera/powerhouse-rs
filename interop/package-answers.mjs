// Serve the same two packages with a TypeScript and a Rust server, and compare
// the answers. One package has a subgraph, and the other one its scalars.
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { parse } from "graphql";
import { archive } from "./archive.mjs";
import * as scalars from "./package-answers/scalars.ts";
import { Shop } from "./package-answers/shop.ts";
import { startServer } from "./server.ts";
import { start } from "./target.mjs";

const REQUESTS = [
  [`{ find(sku: " ab-1 ", range: { from: 1, to: 2 }) }`],
  [
    `query ($sku: Sku, $lines: [Line!]) { find(sku: $sku, lines: $lines) }`,
    { sku: "ab-1", lines: [{ sku: "cd-2", more: ["ef-3"], extra: {} }] },
  ],
  [`{ find(lines: { sku: "ab-1", size: LARGE }) }`],
  [`{ span(span: { to: 2, more: 1 }) }`],
  [`query ($span: Span) { span(span: $span) }`, { span: { to: 2, a: 1 } }],
  [`{ find(sku: null) wares { ... on Pen { ink } ... on Cup { volume } } }`],
  [`{ made { __typename ... on Pen { ink } ... on Cup { volume } } }`],
  // The fields of the second cart see what the first one added.
  [
    `mutation { one: cart { operation add(sku: "ab-1") }
      two: cart { again { operation add(sku: "cd-2") } } }`,
  ],
  [`mutation { cart { add(sku: "ef-3") } }`],
  [`mutation { cart { again { add(sku: "three") } } }`],
  [`{ __type(name: "Sku") { kind description } }`],
  // Values that the scalars refuse, also in a list and in an input object.
  [`{ find(sku: "one") }`],
  [`{ find(sku: 7) }`],
  [`{ find(range: { from: 1, to: 2.5, by: 1 }) }`],
  [`query ($to: Int) { find(range: { from: 1, to: $to }) }`, { to: 2 }],
  [`{ find(lines: [{ sku: "ab-1", more: ["cd-2", "two"] }]) }`],
  [`query ($sku: Sku) { find(sku: $sku) }`, { sku: "one" }],
  [
    `query ($lines: [Line!]) { find(lines: $lines) }`,
    { lines: [{ sku: "ab-1", more: ["cd-2", "two"] }] },
  ],
  [`{ grow(text: "x") }`],
  // Nothing runs if one of the values is wrong.
  [`mutation { one: order(sku: "ab-1") two: order(sku: "two") }`],
  // Of the scalars that each server has, only one checks its values.
  [`{ free(wallet: "none", page: "none", at: "none") }`],
  [`{ find(lines: [{ sku: "ab-1", wallet: "none" }]) }`],
  [`{ free(extra: 5) }`],
  [`{ find(lines: [{ sku: "ab-1", extra: [1] }]) }`],
  [`query ($extra: JSONObject) { free(extra: $extra) }`, { extra: "text" }],
];
/** Only the endpoint of the subgraph refuses it in TypeScript. The gateway of
 * the combined endpoint sends the name as a text. */
const ENUM = [`{ free(extra: { a: NO }) }`];
/** The library of the gateway reads one object for a list as a list. */
const POSITION = [
  `query ($sku: String) { find(lines: { sku: "ab-1", more: [$sku] }) }`,
  { sku: "one" },
];

const code = async (name) => {
  const { outputFiles } = await build({
    entryPoints: [
      fileURLToPath(new URL(`package-answers/${name}.ts`, import.meta.url)),
    ],
    bundle: true,
    write: false,
    format: "esm",
    platform: "node",
  });
  return Buffer.from(outputFiles[0].contents);
};
const pack = async (name, kind, entry) =>
  archive(
    name,
    { "code.mjs": await code(entry) },
    {
      extensions: [
        { kind, path: "code.mjs", export: kind === "scalars" ? "*" : "Shop" },
      ].map((extension) => ({ ...extension, options: {} })),
    },
  );
async function ask(url, headers, [query, variables]) {
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ query, variables }),
    signal: AbortSignal.timeout(20_000),
  });
  const { data, errors } = await response.json();
  const shown = errors?.map(({ message, extensions }) => ({
    message,
    code: extensions?.code,
  }));
  return { status: response.status, data: data ?? null, errors: shown };
}

const registry = new Map(
  Object.entries(scalars).map(([name, definition]) => [
    name,
    { definition, packageName: "@team/scalars" },
  ]),
);
const shop = new Shop();
shop.typeDefs = parse(shop.sdl);
const open = [];
try {
  const ts = await startServer([], undefined, undefined, [], undefined, {
    scalars: registry,
    subgraphs: [shop],
  });
  open.push(ts);
  const rs = await start({
    kind: "native",
    settings: { node: {}, authorization: {} },
    packages: [
      await pack("@team/scalars", "scalars", "scalars"),
      await pack("@team/shop", "subgraph", "shop"),
    ],
  });
  open.push(rs);
  const authorization = rs.token;
  const differences = [];
  for (const [route, requests] of [
    ["/graphql/shop", [...REQUESTS, ENUM, POSITION]],
    ["/graphql", REQUESTS],
  ])
    for (const request of requests) {
      const [expected, actual] = await Promise.all([
        ask(new URL(route, ts.url), {}, request),
        ask(new URL(route, rs.url), { authorization }, request),
      ]);
      // The gateway of TypeScript replaces the reason of a refusal.
      const [error] = expected.errors ?? [];
      const hidden = error?.message === "400: Bad Request";
      try {
        if (hidden) assert.equal(actual.status, 400);
        else assert.deepEqual(actual, expected);
      } catch {
        differences.push({ route, request, expected, actual });
      }
    }
  if (differences.length)
    console.error(JSON.stringify(differences, null, 2).slice(0, 20_000));
  assert.equal(differences.length, 0, "the servers answer differently");
  console.log(
    `PASS ${REQUESTS.length} requests to a package get the same answers on both servers`,
  );
} finally {
  for (const server of open) await server.close();
}
