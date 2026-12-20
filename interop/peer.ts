import { execFile } from "node:child_process";
import { resolve } from "node:path";
import { promisify } from "node:util";

export type External = { filePath: string; exportName: string };
type Host = "native" | "embedded" | External;
type Checkpoint = {
  model: string;
  document: string;
  operations: number;
  operationIds: string[];
  pending: number;
};
export type Snapshot = Checkpoint & {
  global: Record<string, unknown>;
  hash: string;
};
type Exchange = {
  pulled: number;
  pushed: number;
  received: number;
  acknowledged: number;
};

const binary = resolve("target/debug/powerhouse-rs");
const run = promisify(execFile);

export function cli(file: string, host: Host = "native") {
  function invoke(
    cmd: "follow",
    drive: string,
    document: string,
    ...type: [] | [string]
  ): Promise<Checkpoint>;
  function invoke(
    cmd: "sync",
    url: string,
  ): Promise<Snapshot & { exchange: Exchange }>;
  function invoke(
    cmd: "create" | "edit" | "show",
    ...args: string[]
  ): Promise<Snapshot>;
  async function invoke(cmd: string, ...args: string[]): Promise<Checkpoint> {
    const options =
      typeof host === "object"
        ? ["--module", host.filePath, "--export", host.exportName]
        : host === "embedded"
          ? ["--bundle", "target/model.js"]
          : [];
    const { stdout } = await run(binary, [...options, file, cmd, ...args], {
      timeout: 30_000,
      // Neither embedded nor native execution may fall back to a Node process.
      env:
        typeof host === "object" ? process.env : { ...process.env, PATH: "" },
    });
    const result = JSON.parse(stdout);
    if (cmd !== "follow" && result.global === null)
      throw new Error("Missing document state");
    return result;
  }
  return invoke;
}
