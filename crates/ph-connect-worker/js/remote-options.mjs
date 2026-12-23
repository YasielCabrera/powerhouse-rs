// The settings of one remote. The names are those of TypeScript.
const durations = [
  "pollIntervalMs",
  "retryBaseDelayMs",
  "retryMaxDelayMs",
  "requestTimeoutMs",
];
// The longest time that a timer can wait.
const LONGEST = 2 ** 31 - 1;

function known(settings, names) {
  const entries = Object.entries(settings ?? {});
  return Object.fromEntries(
    entries.filter(([name, value]) => value != null && names.includes(name)),
  );
}
export function remoteParameters(settings) {
  const parameters = known(settings, durations);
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
  const { pollBehavior } = settings ?? {};
  if (![undefined, null, "auto", "manual"].includes(pollBehavior))
    throw Error('"pollBehavior" option must be "auto" or "manual"');
  return settings ?? {};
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
