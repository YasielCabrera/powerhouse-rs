// Starts workerd, the open source runtime of Cloudflare Workers. This needs no
// account and no network.
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
import runtime from "workerd";

/**
 * Serves the Worker `main` of this configuration on a free port of this
 * computer. The configuration embeds files of the folder `modules`.
 */
export async function serve(modules, { services = [], worker }) {
  const config = join(modules, "config.capnp");
  writeFileSync(
    config,
    `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    ${['(name = "main", worker = .main)', ...services].join(",\n    ")},
  ],
  sockets = [(name = "http", address = "127.0.0.1:0", http = (), service = "main")],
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
    { stdio: ["ignore", "pipe", "pipe", "pipe"] },
  );
  let log = "";
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (data) => (log += data));
  const exit = new Promise((done) => child.once("close", done));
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
  ]);
  return {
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
      child.kill("SIGKILL");
      await exit;
    },
  };
}
