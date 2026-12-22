import { createHash } from "node:crypto";
import { firstDiff } from "../driver.mjs";

function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === "object")
    return Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((k) => [k, canonical(value[k])]),
    );
  return value;
}
// These are the existing protocol's identifiers and state checksum.
export function expected(fixture, observation, id, keys, receipts) {
  const { state, order } = observation;
  const history = order.map((n) => {
    const { peer, type, input } = fixture.writes[n];
    const actionId = receipts[n];
    const operationId = createHash("sha1")
      .update([id, "global", fixture.branch, actionId].join(":"))
      .digest("hex")
      .slice(0, 32);
    return {
      operationId,
      actionId,
      signer: keys[peer],
      type,
      input,
      error: null,
      denied: null,
    };
  });
  const hash = createHash("sha1")
    .update(JSON.stringify(canonical(state)))
    .digest("base64");
  return {
    id,
    branch: fixture.branch,
    model: fixture.model,
    version: fixture.version,
    state,
    hash,
    history,
  };
}

export function idle(channels, count = 1) {
  const field = (path, expected, actual) =>
    firstDiff(expected, actual, "$.channels" + path);
  if (!Array.isArray(channels)) return field("", [], channels);
  if (channels.length !== count)
    return field(".length", count, channels.length);
  for (const [n, ch] of channels.entries()) {
    for (const k of ["pending", "held", "failed"])
      if (ch?.[k] !== 0) return field("[" + n + "]." + k, 0, ch?.[k]);
    for (const k of ["received", "acked"]) {
      if (!Number.isSafeInteger(ch?.[k]) || ch[k] < 0)
        return field("[" + n + "]." + k, "nonnegative integer", ch?.[k]);
    }
  }
  return null;
}

export function compareCursors({ client, server, late = [] }) {
  const want = [...client, ...late].map((ch) => [ch.acked, ch.received]).sort();
  const got = server.map((ch) => [ch.received, ch.acked]).sort();
  return firstDiff(want, got, "$.wire.cursors");
}

export function transport(trace) {
  for (const field of ["touch", "poll", "accepted", "offline"])
    if (!(trace[field] > 0))
      return { path: "$.wire." + field, expected: ">0", actual: trace[field] };
  return firstDiff(1, trace.lost, "$.wire.lost");
}

export function controls(fixture) {
  const expectedDoc = expected(
    fixture,
    fixture.observations.at(-1),
    "test",
    { client: "c", server: "s" },
    fixture.writes.map((_, i) => String(i)),
  );
  const detected = {};
  for (const [name, mutate] of Object.entries({
    "duplicate-retry": (d) => d.history.push(d.history[1]),
    "lost-offline-edit": (d) => d.history.splice(1, 1),
    "wrong-author": (d) => (d.history[1].signer = "server"),
    "wrong-order": (d) => d.history.reverse(),
    "wrong-checksum": (d) => (d.hash = "incorrect"),
    "wrong-input": (d) => (d.history[1].input.id = "wrong"),
    "incorrect-state": (d) => (d.state.tasks[0].done = false),
    "lost-error": (d) => (d.history[0].error = "unexpected"),
  })) {
    const actual = structuredClone(expectedDoc);
    mutate(actual);
    detected[name] = firstDiff(expectedDoc, actual)?.path;
  }
  const ch = { acked: 0, received: 0, pending: 0, held: 0, failed: 0 };
  for (const field of ["pending", "held", "failed"])
    detected[field] = idle([{ ...ch, [field]: 1 }])?.path;
  detected["swapped-cursor"] = compareCursors({
    client: [{ received: 7, acked: 9 }],
    server: [{ received: 7, acked: 9 }],
  })?.path;
  detected["no-lost-reply"] = transport({
    touch: 1,
    poll: 2,
    accepted: 1,
    offline: 1,
    lost: 0,
  })?.path;
  for (const [label, path] of Object.entries(detected))
    if (!path) throw Error("missed negative control " + label);
  return detected;
}
