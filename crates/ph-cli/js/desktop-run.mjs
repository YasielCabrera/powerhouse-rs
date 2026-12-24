// The upstream shell launches its node sidecar with "run desktop", its
// own cwd, and a stop stream. Forward these to the packaged Rust process.
import { spawn } from "node:child_process";
import { dirname, join } from "node:path";
if (
  process.argv.slice(2).join(" ") !== "run desktop" ||
  process.env.PH_STOP_ON_STDIN !== "1"
)
  throw Error("Expected the Powerhouse desktop supervisor");
const binary = join(
  dirname(process.execPath),
  process.platform === "win32" ? "ph-stack.exe" : "ph-stack",
);
const child = spawn(binary, [], { stdio: "inherit", windowsHide: true });
// On Windows the console gives Ctrl+C to the program too. A signal from here
// would end it at once, before it gives its store back.
for (const signal of ["SIGTERM", "SIGINT"])
  process.on(signal, () => {
    if (process.platform !== "win32") child.kill(signal);
  });
child.on("exit", (code) => {
  process.exitCode = code ?? 1;
});
