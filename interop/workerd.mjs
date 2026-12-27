// Starts workerd, the open source runtime of Cloudflare Workers. This needs no
// account and no network.
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
import runtime from "workerd";

/** Without this, a runtime that hangs would hold up the caller for ever. */
const START = 60_000;

/**
 * Serves the Worker `main` of this configuration on this computer. The
 * configuration embeds files of the folder `modules`.
 *
 * - `port`: a free one without it.
 * - `first`: the service that gets the requests instead of `main`.
 * - `http`: options for the requests that arrive.
 * - `env`: variables, for bindings that read them. Secrets then do not get
 *   into the file of the configuration.
 * - `file`: the name of this file, for several servers of one folder.
 * - `print`: writes the log of the Worker to this terminal.
 */
export async function serve(
  modules,
  {
    services = [],
    worker,
    port: wanted = 0,
    first = "main",
    http = "",
    env = {},
    file = "config.capnp",
    print = false,
  },
) {
  const config = join(modules, file);
  writeFileSync(
    config,
    `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    ${['(name = "main", worker = .main)', ...services].join(",\n    ")},
  ],
  sockets = [(name = "http", address = "127.0.0.1:${wanted}", http = (${http}), service = "${first}")],
);
const main :Workerd.Worker = (
  compatibilityDate = "2026-12-01",
  ${worker}
);
`,
  );
  const child = spawn(
    // The path of the program for this system.
    runtime.default,
    ["serve", "--experimental", "--control-fd=3", config],
    {
      stdio: ["ignore", "pipe", "pipe", "pipe"],
      env: { ...process.env, ...env },
    },
  );
  let log = "";
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (data) => {
      if (print) process.stderr.write(data);
      // On Windows its lines end with two characters.
      else log += String(data).replaceAll("\r\n", "\n");
    });
  const kill = () => child.kill("SIGKILL");
  process.once("exit", kill);
  const exit = new Promise((done) => child.once("close", done)).finally(() =>
    process.off("exit", kill),
  );
  let late;
  const port = await Promise.race([
    new Promise((done) =>
      createInterface({ input: child.stdio[3] }).on("line", (line) => {
        const message = JSON.parse(line);
        if (message.event === "listen") done(message.port);
      }),
    ),
    exit.then((code) => {
      throw Error(`workerd ended with ${code}: ${log}`);
    }),
    new Promise((_, fail) => {
      late = setTimeout(() => {
        kill();
        fail(Error(`workerd did not start in ${START} ms: ${log}`));
      }, START);
    }),
  ]).finally(() => clearTimeout(late));
  return {
    url: `http://127.0.0.1:${port}`,
    /** What the Worker and the runtime wrote. */
    log: () => log,
    exit,
    /** The JSON that the Worker answers to this path. */
    async ask(path, init) {
      try {
        const answer = await fetch(`http://127.0.0.1:${port}/${path}`, {
          signal: AbortSignal.timeout(120_000),
          ...init,
        });
        const body = await answer.text();
        if (answer.status !== 200) throw Error(`${answer.status} ${body}`);
        return JSON.parse(body);
      } catch (error) {
        throw Error(`${path} failed. workerd wrote: ${log}`, { cause: error });
      }
    },
    async stop() {
      kill();
      await exit;
    },
  };
}

/**
 * The entries of a log. The server writes each as one JSON object. A line of a
 * test or of the runtime is plain text, and becomes an entry with this message.
 */
export function entries(log) {
  return log
    .split("\n")
    .filter(Boolean)
    .map((line) => {
      try {
        const entry = JSON.parse(line);
        if (typeof entry?.message === "string") return entry;
      } catch {
        // It is plain text.
      }
      return { message: line };
    });
}
