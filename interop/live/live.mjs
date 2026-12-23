// Shared by the checks against services that are not on this computer. A check
// reads its access from the environment, ends without a failure when it has
// none, prints no secret and removes what it created.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";

const secrets = new Set();
const redact = (text) => {
  for (const secret of secrets) text = text.replaceAll(secret, "[secret]");
  return text;
};
/** Hide a value that the check gets while it runs. */
export const hide = (secret) => secret && secrets.add(secret);
export const say = (text) => console.log(redact(String(text)));

/** The access to a service. Names in `secret` never appear in the output. */
export function access({ needs, optional = [], secret = [] }) {
  const missing = needs.filter((name) => !process.env[name]?.trim());
  if (missing.length) {
    console.log(`SKIP  Not run. Set ${missing.join(", ")} first.`);
    process.exit(0);
  }
  const names = [...needs, ...optional];
  const values = names.map((name) => [name, process.env[name]?.trim()]);
  for (const [name, value] of values)
    if (value && secret.includes(name)) secrets.add(value);
  return Object.fromEntries(values);
}

const program = (name) =>
  resolve("target/debug", name + (process.platform === "win32" ? ".exe" : ""));
/** The programs get the system variables and nothing else of this shell. */
const system = Object.fromEntries(
  Object.entries(process.env).filter(([name]) =>
    /^(PATH|HOME|USERPROFILE|SystemRoot|APPDATA|LOCALAPPDATA|LANG|TMPDIR|TEMP|TMP)$/i.test(
      name,
    ),
  ),
);

/**
 * Run one check in a temporary folder. `undo` registers a step that removes
 * something from the service. All steps run, also after a failure.
 */
export async function live(service, check) {
  const folder = mkdtempSync(join(tmpdir(), "ph-live-"));
  const steps = [];
  const undo = (what, step) => steps.unshift([what, step]);
  // Each step runs once, also when a signal ends the check.
  let cleaning;
  const clean = () =>
    (cleaning ??= (async () => {
      for (const [what, action] of steps)
        try {
          await action();
        } catch (error) {
          problem(`Could not remove ${what}. Remove it yourself`, error);
        }
      rmSync(folder, { recursive: true, force: true });
    })());
  for (const signal of ["SIGINT", "SIGTERM"])
    process.once(signal, async () => {
      say("Stopped. Removing what this check created.");
      await clean();
      process.exit(1);
    });
  const ph = async (args, { env = {}, onError, input } = {}) => {
    const running = promisify(execFile)(program("ph-rs"), args, {
      cwd: folder,
      env: { ...system, ...env },
      timeout: 15 * 60 * 1000,
      maxBuffer: 64 * 1024 * 1024,
    });
    running.child.stdin.end(input);
    if (onError) running.child.stderr.on("data", (part) => onError(`${part}`));
    return (await running).stdout;
  };
  const json = async (...args) => JSON.parse(await ph(...args));
  /** An administrator of the test server, and the token to act as one. */
  const administrator = async () => {
    const input = randomUUID() + "\n";
    const data = ["--data-dir", "server"];
    const { account } = await json(
      [...data, "identity", "create", "--password-stdin"],
      { input },
    );
    await ph([...data, "identity", "grant"]);
    const token = await ph([...data, "access-token", "--expiry", "1d"]);
    secrets.add(token.trim());
    return { address: account.address, token: token.trim() };
  };
  const start = async (settings, env = {}) => {
    const file = join(folder, "server.json");
    writeFileSync(file, JSON.stringify(settings), { mode: 0o600 });
    const child = spawn(program("ph-switchboard"), ["--config", file], {
      cwd: folder,
      env: { ...system, ...env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let log = "";
    child.stderr.on("data", (part) => (log = (log + part).slice(-8000)));
    const exited = once(child, "exit");
    const lines = createInterface({ input: child.stdout });
    const first = await Promise.race([
      once(lines, "line", { signal: AbortSignal.timeout(60000) }),
      exited.then(() => {
        throw Error("The server did not start.\n" + log);
      }),
    ]);
    const stop = async () => {
      if (child.exitCode !== null) return;
      await requestStop(child.pid);
      const killed = setTimeout(() => child.kill("SIGKILL"), 30000);
      await exited;
      clearTimeout(killed);
    };
    undo("the server", stop);
    return { url: JSON.parse(first[0]).url, stop, log: () => log };
  };
  const version = (await ph(["--version"])).trim();
  let failed = false;
  const problem = (what, error) => {
    failed = true;
    say(`FAIL  ${what}\n${error.stack ?? error}`);
  };
  /** Report one result and continue, so that one run finds every problem. */
  const step = async (what, action) => {
    try {
      const detail = await action();
      say(`PASS  ${what}${detail ? `: ${detail}` : ""}`);
    } catch (error) {
      problem(what, error);
    }
  };
  try {
    await check({ folder, undo, ph, json, administrator, start, step });
  } catch (error) {
    problem(service, error);
  }
  await clean();
  const { stdout } = await promisify(execFile)("git", [
    ...["rev-parse", "--short", "HEAD"],
  ]).catch(() => ({ stdout: "" }));
  const date = new Date().toISOString().slice(0, 10);
  const result = failed ? "failed" : "passed";
  say(
    `| ${service} | ${date} | ${version}, ${stdout.trim()} | ${result} | for docs/qualification.md`,
  );
  process.exitCode = failed ? 1 : 0;
}

export async function graphql(url, query, variables = {}, token) {
  const response = await fetch(url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      ...(token ? { authorization: `Bearer ${token}` } : {}),
    },
    body: JSON.stringify({ query, variables }),
    signal: AbortSignal.timeout(60000),
  });
  const answer = await response.json();
  assert(response.ok && !answer.errors, JSON.stringify(answer));
  return answer.data;
}
