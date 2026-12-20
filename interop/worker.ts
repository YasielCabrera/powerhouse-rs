// A trusted module runs in one long-lived Node process. Reserve stdout for JSON.
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { openModel } from "./host.ts";

console.log = console.info = console.debug = console.error;
const [specifier, exportName] = process.argv.slice(2);
const url = /^[./]/.test(specifier) ? pathToFileURL(specifier).href : specifier;
const { definition, step } = openModel((await import(url))[exportName]);
process.stdout.write(JSON.stringify(definition) + "\n");
for await (const line of createInterface({ input: process.stdin })) {
  try {
    process.stdout.write(step(line) + "\n");
  } catch (error) {
    process.stdout.write(JSON.stringify({ error: String(error) }) + "\n");
  }
}
