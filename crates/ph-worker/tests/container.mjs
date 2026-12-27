// The companion in a real container, which workerd gets from the Docker of this
// computer. It needs one more image from the internet, the proxy that also
// `wrangler dev` puts in front of a container. Every container of the check is
// removed.
//   cargo build -p ph-extensions --bin ph-extension-host
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/container.mjs [--image NAME]
//
// Without a name, it makes an image with the program of target/debug. The build
// of docker/companion.Dockerfile takes too long for a test, and only copies
// another build of the same program.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { check, finish, OPEN, pack, until } from "./harness.mjs";

const { values } = parseArgs({
  options: { image: { type: "string" } },
});
// The one of the wrangler in examples/cloud.
const PROXY =
  "cloudflare/proxy-everything:3cb1195@sha256:0ef6716c52430096900b150d84a3302057d6cd2319dae7987128c85d0733e3c8";
const session = `ph-check-${randomBytes(4).toString("hex")}`;
if (process.platform !== "linux") {
  console.log("skip The container: only Linux has the program for it");
  process.exit();
}
const root = fileURLToPath(new URL("../../../", import.meta.url));
const docker = (...args) =>
  execFileSync("docker", args, { cwd: root, encoding: "utf8" }).trim();
const socket = process.env.DOCKER_HOST ?? "unix:/var/run/docker.sock";
const engine = `socketPath = "${socket}", containerEgressInterceptorImage = "${PROXY}", sessionId = "${session}"`;
const folder = mkdtempSync(join(tmpdir(), "ph-container-"));
const image = values.image ?? `${session}:test`;
const all = (...args) =>
  docker("ps", "-q", "--filter", `name=${session}`, ...args)
    .split("\n")
    .filter(Boolean);
/** Without the proxies. */
const list = () => all("--filter", `ancestor=${image}`);

const TOOLS = `
import { execFileSync } from "node:child_process";
let calls = 0;
export const Tools = {
  name: "tools",
  sdl: "type Query { shell: String! calls: Int! wait: Int user: Int! }",
  resolvers: { Query: {
    shell: () => execFileSync(process.execPath, ["-p", "6 * 7"]).toString().trim(),
    calls: () => ++calls,
    wait: () => new Promise(() => console.log("The call waits")),
    user: () => process.getuid(),
  } },
};`;

try {
  if (!values.image) {
    copyFileSync(
      join(root, "target/debug/ph-extension-host"),
      join(folder, "ph-extension-host"),
    );
    docker(
      ...["build", "-q", "-f", "docker/companion.Dockerfile", "-t", image],
      ...["--build-context", `build=${folder}`, "."],
    );
  }
  docker("pull", "-q", PROXY);
  await check(
    "Code that needs Node runs in a container",
    { ...OPEN, extensions: { companion: true } },
    async (host) => {
      host.companion = { image, engine };
      await host.supply([pack("@team/tools", TOOLS, ["subgraph", "Tools"])]);
      await until("the start", async () => {
        const ready = await host.text("/ready");
        return !ready.includes("not started yet");
      });
      assert.equal(await host.text("/ready"), "OK");
      const first = performance.now();
      assert.deepEqual(await host.query("{ shell calls user }"), {
        ...{ shell: "42", calls: 1, user: 1000 },
      });
      const cold = Math.round(performance.now() - first);
      const [container, ...more] = list();
      assert(container, "no container runs");
      assert.deepEqual(more, []);
      const environment = () =>
        docker("inspect", "-f", "{{json .Config.Env}}", ...list());
      const token = /PH_EXTENSION_HOST_TOKEN=([0-9a-f]{64})/;
      const [, secret] = environment().match(token);
      assert(!environment().includes("PH_RENOWN"), "a secret of the server");

      // The container ends in a call. The next call starts another one, which
      // has another token.
      const waits = host.ask("{ wait }");
      await until("the call", () => host.count("The call waits") > 0);
      docker("kill", container);
      const { errors } = await waits;
      assert.match(errors[0].message, /the connection to the companion/);
      assert.deepEqual(await host.query("{ calls }"), { calls: 1 });
      const [, next] = environment().match(token);
      assert.notEqual(next, secret);
      assert(!host.server.log().includes(next), "the log has the token");

      // It sleeps by itself, and a call wakes it.
      await until("the sleep of the container", () => !list().length);
      assert.deepEqual(await host.query("{ calls }"), { calls: 1 });
      return `the first call took ${cold} ms`;
    },
    { TEST_SLEEP: "1000" },
  );
} finally {
  const left = all("-a");
  if (left.length) docker("rm", "-f", ...left);
  if (!values.image) docker("image", "rm", "-f", image);
  rmSync(folder, { recursive: true, force: true });
}
finish();
