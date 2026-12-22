// Invoked only by an explicit project export or named host launch on a trusted project.
import { pathToFileURL } from "node:url";
import { writeFileSync } from "node:fs";
const [entry, project, name, path] = process.argv.slice(1);
const { exportHost } = await import(pathToFileURL(entry));
const record = await exportHost(project, name);
writeFileSync(path, JSON.stringify(record), { flag: "wx" });
