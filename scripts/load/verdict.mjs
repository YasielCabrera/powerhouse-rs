// What a load test decides from its measurements.

const median = (values) => values.toSorted((a, b) => a - b)[values.length >> 1];
const round = (value) => Number(value.toFixed(1));

/**
 * Whether memory still grows late in a run. Caches fill at the start, so only
 * the second half counts. Requests that wait for a slow disk need memory for a
 * moment, so the line goes through the lowest sample of each fifth of it. A slow
 * leak passes a short run, because it adds too little there.
 * @param {[number, number | undefined][]} samples seconds and MB
 * @param {number} noise MB that a healthy run can add
 */
export function growth(samples, noise = 16) {
  const known = samples.filter(([, value]) => value !== undefined);
  if (known.length < 8) return undefined;
  const part = (from, to) =>
    known
      .slice(known.length * from, known.length * to)
      .map(([, value]) => value);
  const before = median(part(0.5, 0.75));
  const last = median(part(0.75, 1));
  const half = known.slice(known.length / 2);
  const fifth = (i) => Math.floor((half.length * i) / 5);
  const low = [0, 1, 2, 3, 4]
    .map((i) => half.slice(fifth(i), fifth(i + 1)))
    .filter((part) => part.length)
    .map((part) => part.reduce((a, b) => (b[1] < a[1] ? b : a)));
  const mean = (at) => low.reduce((sum, v) => sum + v[at], 0) / low.length;
  const [time, value] = [mean(0), mean(1)];
  const slope =
    low.reduce((sum, [t, v]) => sum + (t - time) * (v - value), 0) /
    low.reduce((sum, [t]) => sum + (t - time) ** 2, 0);
  const added = slope * (half.at(-1)[0] - half[0][0]);
  return {
    peakMb: round(Math.max(...known.map(([, value]) => value))),
    thirdQuarterMb: round(before),
    lastQuarterMb: round(last),
    mbPerHour: round(slope * 3600),
    grows: added > before * 0.1 + noise,
  };
}

/**
 * Whether an idle program keeps far more memory than it uses, or nobody knows.
 * The program and its threads need a part that does not depend on the use, and
 * the numbers in use do not have the pages of SQLite. A busy moment leaves small
 * blocks in use between free ones, so a tenth of the most memory can stay.
 * @param {{ usedMb?: number, memoryMb: number, pagesMb: number, peakMb: number }} idle
 */
export const hoards = ({ usedMb, memoryMb, pagesMb, peakMb }) =>
  usedMb === undefined || memoryMb > 2 * usedMb + 24 + pagesMb + peakMb / 10;

/** The reasons why a run with these results fails. */
export function failures({
  run,
  check,
  restarted,
  memory,
  server,
  expected,
  restartInRunSeconds,
  idle: rest,
}) {
  const found = [];
  for (const [text, count] of Object.entries(run?.messages ?? {}))
    found.push(`${count} times ${text}`);
  if (!run) found.push("the load did not run");
  if (!check?.replicas) found.push("the documents were not compared");
  if (run?.requests.edit?.count && !run.requests.event?.count)
    found.push("no subscriber heard of an edit");
  if (check?.different.length)
    found.push(
      `${check.different.length} documents differ between a client and the server, such as ${check.different[0]}`,
    );
  if (check?.unheard.length)
    found.push(
      `${check.unheard.length} subscribers missed changes, such as ${check.unheard[0]}`,
    );
  // A run that never came to these cases says nothing about them.
  if (expected?.renewal && !run?.requests.renew?.count)
    found.push("no client renewed its token");
  if (expected?.renewal && !run?.ends["credential-revoked"])
    found.push("the server ended no subscription with an old token");
  if (expected?.slow && !run?.ends.SUBSCRIPTION_LAGGED)
    found.push("no subscriber fell behind");
  if (expected?.restart && restartInRunSeconds === undefined)
    found.push("the server did not start again during the run");
  if (check?.missingEdits.length)
    found.push(
      `the server lost ${check.missingEdits.length} of ${check.checkedEdits} accepted edits, such as ${check.missingEdits[0]}`,
    );
  if (!restarted) found.push("the server was not started again");
  if (restarted?.missingEdits.length)
    found.push(
      `the server lost ${restarted.missingEdits.length} accepted edits when it started again, such as ${restarted.missingEdits[0]}`,
    );
  if (server?.errors)
    found.push(`the server answered ${server.errors} requests with an error`);
  if (server?.errorLines.length)
    found.push(
      `the server logged ${server.errorLines.length} errors, such as ${server.errorLines[0]}`,
    );
  for (const name of ["used", "server", "postgres", "clients"])
    if (memory?.[name]?.grows)
      found.push(
        `the memory ${name === "used" ? "in use of the server" : `of the ${name}`} grows: ${memory[name].thirdQuarterMb} MB, then ${memory[name].lastQuarterMb} MB, ${memory[name].mbPerHour} MB per hour`,
      );
  for (const [name, idle] of Object.entries((expected?.idle && rest) || {}))
    if (hoards(idle))
      found.push(
        `the idle ${name} keeps ${idle.memoryMb} MB, with ${idle.usedMb} in use`,
      );
  return found;
}

/** At most `most` of the samples, in equal steps, with the last one. */
export function thin(samples, most) {
  const step = Math.ceil(samples.length / most);
  return samples.filter((_, i) => (samples.length - 1 - i) % step === 0);
}
