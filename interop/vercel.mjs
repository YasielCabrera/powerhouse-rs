// A fleet whose servers are the containers of a project that
// `ph-rs cloud init --platform vercel` made. Docker runs the commands of its
// vercel.json, with the disk of the platform: nothing can be written but /tmp.
//   PH_TEST_IMAGE=powerhouse-switchboard   the image of the server
import { execFile, execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseEnv, promisify } from "node:util";
import { Fleet } from "./fleet.mjs";
import { PUBLIC, first } from "./target.mjs";

const run = promisify(execFile);
const docker = (...args) => run("docker", args, { maxBuffer: 1 << 26 });
const phrs = fileURLToPath(new URL("../target/debug/ph-rs", import.meta.url));
const read = (path) => JSON.parse(readFileSync(path, "utf8"));

/** The settings of the project with the ones of a test. */
function merge(own, test) {
  if (!test || typeof test !== "object" || Array.isArray(test)) return test;
  const base = own && typeof own === "object" ? own : {};
  const parts = Object.entries(test).map(([name, value]) => [
    name,
    merge(base[name], value),
  ]);
  return { ...base, ...Object.fromEntries(parts) };
}

export class VercelProject extends Fleet {
  direct = true;
  image = `ph-test-${randomUUID()}`;
  constructor(settings, secrets) {
    super(settings, secrets);
    this.project = join(this.disk, "project");
    // The project says where the files are.
    this.settings.attachments = settings.attachments ?? {};
  }
  async open() {
    await super.open();
    const { AWS_ENDPOINT: bucket } = this.files.env;
    const options = {
      platform: "vercel",
      image: process.env.PH_TEST_IMAGE,
      region: "fra1",
      url: PUBLIC,
      admin: `0x${"1".repeat(40)}`,
      bucket: `${bucket}/files`,
    };
    const args = Object.entries(options).flatMap(([name, value]) => [
      `--${name}`,
      value,
    ]);
    await run(phrs, ["cloud", "init", this.project, ...args]);
    this.own = read(join(this.project, "server/switchboard.json"));
    // What a person writes into the file with the secrets.
    const filled = {
      PH_REACTOR_DATABASE_URL: this.variables.PH_REACTOR_DATABASE_URL,
      PH_ATTACHMENT_S3_ACCESS_KEY_ID: "local",
      PH_ATTACHMENT_S3_SECRET_ACCESS_KEY: "test",
    };
    const text = readFileSync(join(this.project, ".prod.vars"), "utf8");
    const empty = Object.entries(parseEnv(text)).filter(([, value]) => !value);
    for (const [name] of empty)
      if (!filled[name]) throw Error(`nobody knows the value of ${name}`);
    const { DATABASE_URL } = this.variables;
    this.variables = {
      ...parseEnv(text),
      ...filled,
      ...(DATABASE_URL && { DATABASE_URL }),
      // Several containers share the network of this computer.
      PH_SWITCHBOARD_HOST: "127.0.0.1",
      PH_SWITCHBOARD_PORT: "0",
    };
  }
  /** Builds the image of the project with the settings of the test. */
  async launch() {
    this.opened ??= this.open();
    await this.opened;
    const file = join(this.project, "server/switchboard.json");
    writeFileSync(file, JSON.stringify(merge(this.own, this.complete())));
    const { services, daemons } = read(join(this.project, "vercel.json"));
    const { root, entrypoint, command } = services.switchboard;
    const folder = join(this.project, root);
    const from = ["--file", join(folder, entrypoint), folder];
    await docker("build", "--quiet", "--tag", this.image, ...from);
    this.commands = {
      requests: [this.image, ...command],
      // A daemon also names its program.
      background: [
        ...["--entrypoint", daemons.background.command[0], this.image],
        ...daemons.background.command.slice(1),
      ],
    };
    return super.launch();
  }
  async startOne(place) {
    const variables = { ...this.variables, ...this.secrets };
    const name = `ph-test-${randomUUID()}`;
    const args = ["run", "--rm", "--name", name, "--network", "host"];
    args.push("--read-only", "--tmpfs", "/tmp:exec,mode=1777");
    // The folder of the test belongs to this account.
    args.push("--user", `${process.getuid()}:${process.getgid()}`);
    // What an operator adds to the image: packages, and files that the settings
    // name.
    const { apps = [] } = this.settings.workflowOauth ?? {};
    const files = apps.flatMap(({ clients }) => Object.values(clients));
    for (const path of [this.disk, ...files])
      args.push("--volume", `${path}:${path}:ro`);
    for (const name of Object.keys(variables)) args.push("--env", name);
    const role = place === "background" ? "background" : "requests";
    const child = spawn("docker", [...args, ...this.commands[role]], {
      env: { ...process.env, ...variables },
      stdio: ["ignore", "pipe", "pipe"],
    });
    const quiet = { stdio: "ignore" };
    const server = await first(child, {
      kill: () => docker("kill", name).catch(() => {}),
      stop: () => docker("stop", "--time", "60", name),
      end: () => {
        try {
          execFileSync("docker", ["kill", name], quiet);
        } catch {
          // It ended already.
        }
      },
    });
    this.graphs = server.graphs;
    this.servers.set(place, server);
  }
  async close() {
    await super.close();
    if (this.commands) await docker("rmi", "--force", this.image);
  }
}
