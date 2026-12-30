// Runs the test programs of `cargo test`, two at a time. Cargo starts each one
// after the end of the one before, and many of them only wait: for a process, a
// pause or the disk.
//   node scripts/test-programs.mjs [arguments of cargo test] [-- arguments of each program]
import { spawn, spawnSync } from "node:child_process";
import { statSync } from "node:fs";
import { delimiter, dirname, relative } from "node:path";

/** More would change what the tests with a limit for their time measure. */
const AT_ONCE = 2;
/**
 * The minutes for one program. The longest one needs about five. One that hangs
 * would last until the limit of its CI job, which then shows none of the output.
 */
const MINUTES = 15;

const all = process.argv.slice(2);
const end = all.includes("--") ? all.indexOf("--") : all.length;
const [args, own] = [all.slice(0, end), all.slice(end + 1)];
const built = spawnSync(
  "cargo",
  ["test", ...args, "--no-run", "--message-format=json-render-diagnostics"],
  {
    encoding: "utf8",
    maxBuffer: 1 << 28,
    stdio: ["ignore", "pipe", "inherit"],
  },
);
if (built.status) process.exit(1);
const { stdout } = spawnSync("rustc", ["--print", "target-libdir"], {
  encoding: "utf8",
});
// The tests of a macro need the libraries of the compiler, as with Cargo.
const search =
  {
    win32: "PATH",
    darwin: "DYLD_FALLBACK_LIBRARY_PATH",
  }[process.platform] ?? "LD_LIBRARY_PATH";
const libraries = [stdout.trim(), process.env[search]];
const programs = built.stdout
  .split("\n")
  .filter((line) => line.startsWith("{"))
  .map((line) => JSON.parse(line))
  .filter(({ profile, executable }) => profile?.test && executable)
  .map((made) => ({ ...made, size: statSync(made.executable).size }))
  // A large one has many tests, and it must not begin when all others are done.
  .sort((a, b) => b.size - a.size);
if (!programs.length) throw Error("Cargo built no test program");

/** As in `.cargo/config.toml`, which counts for programs that Cargo starts. */
const STACK = String(8 << 20);

const failed = [];
async function run({ executable, manifest_path, target }) {
  const cwd = dirname(manifest_path);
  const child = spawn(executable, own, {
    cwd,
    env: {
      RUST_MIN_STACK: STACK,
      ...process.env,
      [search]: libraries.filter(Boolean).join(delimiter),
      CARGO: "cargo",
      CARGO_MANIFEST_DIR: cwd,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const output = [];
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (data) => output.push(data));
  const began = Date.now();
  const code = await new Promise((done) => {
    child.on("error", (error) => done(error.message));
    child.on("close", (code, signal) => done(signal ?? code));
    const limit = setTimeout(() => {
      child.kill("SIGKILL");
      // A process that a test started can still have them.
      child.stdout.destroy();
      child.stderr.destroy();
      done(`still ran after ${MINUTES} minutes. The output names the test`);
    }, MINUTES * 60_000);
    limit.unref();
  });
  const name = relative(process.cwd(), executable);
  const seconds = Math.round((Date.now() - began) / 1000);
  console.log(`     Running ${target.name} (${name}), ${seconds} s`);
  process.stdout.write(Buffer.concat(output));
  if (code !== 0) failed.push(`${name}: ${code}`);
}
const waiting = programs.values();
await Promise.all(
  Array.from({ length: AT_ONCE }, async () => {
    for (const program of waiting) await run(program);
  }),
);
if (failed.length) {
  console.error(`Test programs that failed:\n  ${failed.join("\n  ")}`);
  process.exitCode = 1;
}
