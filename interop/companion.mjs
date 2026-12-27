// Starts the program ph-extension-host beside a Worker. A test needs no
// container for it, and nothing leaves this computer.
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { createInterface } from "node:readline";

const START = 60_000;

/**
 * - `program`: the path of the program.
 * - `listen`: the address of an earlier one, which a Worker knows already.
 * - `token`: the one of the Worker. Without it, the program gets a new one.
 * - `args`: its arguments. The program itself has none.
 * - `print`: writes what the program says to this terminal.
 */
export async function startCompanion(
  program,
  { args = [], listen = "127.0.0.1:0", token = newToken(), print = false } = {},
) {
  const child = spawn(program, args, {
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      ...process.env,
      PH_EXTENSION_HOST_TOKEN: token,
      PH_EXTENSION_HOST_LISTEN: listen,
    },
  });
  let log = "";
  child.stderr.on("data", (data) => {
    if (print) process.stderr.write(data);
    log += data;
  });
  const kill = () => child.kill("SIGKILL");
  process.once("exit", kill);
  const exit = new Promise((done) => {
    child.once("error", (error) => done((log += error)));
    child.once("close", done);
  }).finally(() => process.off("exit", kill));
  const late = setTimeout(kill, START);
  const listens = new Promise((done) => {
    createInterface({ input: child.stdout }).on("line", (line) => {
      const [, address] = line.split("listens on ");
      if (address) done(address);
    });
  });
  const address = await Promise.race([
    listens,
    exit.then(() => {
      throw Error(`${program} did not start: ${log}`);
    }),
  ]).finally(() => clearTimeout(late));
  return {
    address,
    token,
    /** What the program wrote about its connections. */
    log: () => log,
    exit,
    async kill() {
      kill();
      await exit;
    },
    /** Ends it as a container ends. */
    async stop() {
      child.kill("SIGTERM");
      await exit;
    },
  };
}
export const newToken = () => randomBytes(32).toString("hex");
