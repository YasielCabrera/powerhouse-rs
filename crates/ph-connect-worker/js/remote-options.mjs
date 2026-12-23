// The settings of one remote. The names are those of TypeScript.
const durations = [
  "pollIntervalMs",
  "retryBaseDelayMs",
  "retryMaxDelayMs",
  "requestTimeoutMs",
];
// The longest time that a timer can wait.
const LONGEST = 2 ** 31 - 1;

// What the Rust worker does in any case. TypeScript can change these too.
const fixed = {
  maxQueueDepth: 100,
  backpressureCheckIntervalMs: 500,
  persistence: "durable",
};

function supported(settings, names) {
  const given = Object.entries(settings ?? {}).filter(([, v]) => v != null);
  return Object.fromEntries(
    given.filter(([name, value]) => {
      if (names.includes(name)) return true;
      if (Object.hasOwn(fixed, name) && value === fixed[name]) return false;
      const only = fixed[name] ? `. It is always ${fixed[name]}` : "";
      throw Error(
        `UnsupportedRemoteOption: this worker does not support "${name}"${only}`,
      );
    }),
  );
}
export function remoteParameters(settings) {
  const parameters = supported(settings, durations);
  for (const [name, value] of Object.entries(parameters)) {
    if (typeof value !== "number" || !Number.isFinite(value) || value < 0)
      throw Error(`"${name}" parameter must be a number of milliseconds`);
    // A sign-out and a restart wait for the request that runs.
    if (name === "requestTimeoutMs" && (value < 1 || value > 60_000))
      throw Error(`"${name}" parameter must be between 1 and 60000`);
    parameters[name] = Math.min(LONGEST, Math.ceil(value));
  }
  return parameters;
}
export function remoteOptions(settings) {
  const options = supported(settings, ["pollBehavior", "sinceTimestampUtcMs"]);
  const { pollBehavior = "auto", sinceTimestampUtcMs: since = "0" } = options;
  if (!["auto", "manual"].includes(pollBehavior))
    throw Error('"pollBehavior" option must be "auto" or "manual"');
  if (
    typeof since !== "string" ||
    !(/^\d{1,15}$/.test(since) || /^\d{4}-.*T.*Z$/.test(since)) ||
    (since.endsWith("Z") && Number.isNaN(Date.parse(since)))
  )
    throw Error(
      '"sinceTimestampUtcMs" option must be a time such as "2026-01-31T00:00:00.000Z"',
    );
  // One form for the many that a browser accepts.
  if (since.endsWith("Z"))
    options.sinceTimestampUtcMs = new Date(since).toISOString();
  return options;
}

// The delay after a number of failures in a row, as in TypeScript. The random
// half keeps clients that lost the same server from coming back together.
export function retryDelay(failures, parameters = {}) {
  const { retryBaseDelayMs = 1000, retryMaxDelayMs = 300_000 } = parameters;
  const delay = Math.min(
    retryMaxDelayMs,
    retryBaseDelayMs * 2 ** (failures - 1),
  );
  return delay / 2 + Math.random() * (delay / 2);
}
