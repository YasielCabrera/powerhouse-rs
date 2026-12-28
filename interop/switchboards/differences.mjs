// The reasons why a test runs on only one host. Each one is written where the
// users of a server read it, so a difference that is gone fails the tests.
import { readFileSync } from "node:fs";

const read = (path) =>
  readFileSync(new URL(`../../${path}`, import.meta.url), "utf8");
/** The settings that a Worker does not support. */
const marks = [
  ...read("crates/ph-switchboard/src/config/worker.rs").matchAll(
    /^\s*\(?\s*"([\w.[\]]+)",(?:\s*$| (?:NoMeaning|OtherForm))/gm,
  ),
].map(([, name]) => name);
/** The first cell of each row, and each point of the list for the Worker. */
const rows = read("docs/differences.md")
  .split("\n")
  .filter((line) => line.startsWith("| "))
  .map((line) => line.split(" | ")[0]);
const points = read("docs/worker.md")
  .split("## What does not work yet")[1]
  .split("\n## ")[0]
  .split("\n")
  .filter((line) => line.startsWith("- "));
/** What a Worker with several objects does in another way. */
const several = read("docs/worker.md")
  .split("## Several objects")[1]
  .split("\n## ")[0]
  .split("\n")
  .filter((line) => /^(- |\| )/.test(line));
/** What several servers with one store refuse. */
const refusals = read("docs/operations.md")
  .split("### Several servers with one store")[1]
  .split("\n### ")[0]
  .split("\n")
  .filter((line) => line.startsWith("The start is also refused"));

/** Throws if no document has this difference. It is the name of a setting, or
 * a part of a row, a point or a refusal. */
export function allowed(because) {
  if (!because) throw Error("A test for one host needs a reason in `because`");
  if (marks.includes(because)) return;
  if (because.length > 15)
    if (
      [...rows, ...points, ...several, ...refusals].some((text) =>
        text.includes(because),
      )
    )
      return;
  throw Error(
    `"${because}" is no setting of config/worker.rs, no row of docs/differences.md, no point of "What does not work yet" in docs/worker.md and no refusal of "Several servers with one store" in docs/operations.md`,
  );
}
