// The numbers of the Worker that may not grow unseen. numbers.json has them. A
// pull request that needs more changes the file, so that a reviewer sees it.
import { appendFileSync, readFileSync } from "node:fs";

const FILE = "crates/ph-worker/numbers.json";
const stored = JSON.parse(
  readFileSync(new URL("../numbers.json", import.meta.url), "utf8"),
);
/** By how much each one may be larger than in the file. */
const ROOM = { compressedBytes: 0.1, rowsWritten: 0.2, rowsRead: 0.2 };

/** Throws if this number is too large. */
export function compare(name, value) {
  const most = Math.floor(stored[name] * (1 + ROOM[name]));
  if (!(value <= most))
    throw Error(
      `${name} is ${value}. ${FILE} has ${stored[name]}, and at most ${most} is allowed. If the Worker needs this, change the file.`,
    );
}
/** Prints a line, also into the summary of a workflow run. */
export function report(line) {
  console.log("     " + line);
  const { GITHUB_STEP_SUMMARY: summary } = process.env;
  if (summary) appendFileSync(summary, `- ${line}\n`);
}
