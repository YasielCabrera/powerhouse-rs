// Portable metadata for applications that want to inspect or load the same
// code-first contracts without running JavaScript at startup.
import { writeFile } from "node:fs/promises";
import { ledger } from "./ledger.ts";
import { Sprint } from "./sprint.ts";
import { labDrive } from "./drive.ts";
import { Intake } from "./intake.ts";
import { openModel } from "./host.ts";

for (const [file, definition] of [
  ["ledger", openModel(ledger).definition],
  ["sprint", openModel(Sprint).definition],
  ["drive", openModel(labDrive).definition],
  ["intake", openModel(Intake).definition],
] as const) {
  await writeFile(
    "target/" + file + ".definition.json",
    JSON.stringify(definition, null, 2) + "\n",
  );
}
