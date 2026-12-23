// The export of metrics and traces to the official OpenTelemetry Collector. It
// runs in a container on this computer, so nothing leaves it.
import assert from "node:assert/strict";
import { execFile, execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { graphql, live } from "./live.mjs";

const image =
  process.env.PH_LIVE_OTEL_IMAGE ?? "otel/opentelemetry-collector:0.167.0";
try {
  execFileSync("docker", ["info"], { stdio: "ignore", timeout: 20000 });
} catch {
  console.log("SKIP  Not run. Start Docker first.");
  process.exit(0);
}
const docker = async (...args) => {
  const run = promisify(execFile)("docker", args, { maxBuffer: 1 << 26 });
  const { stdout, stderr } = await run;
  return (stdout + stderr).trim();
};
const collector = {
  receivers: { otlp: { protocols: { http: { endpoint: "0.0.0.0:4318" } } } },
  exporters: { debug: { verbosity: "detailed" } },
  service: {
    pipelines: {
      metrics: { receivers: ["otlp"], exporters: ["debug"] },
      traces: { receivers: ["otlp"], exporters: ["debug"] },
    },
  },
};

await live(`OpenTelemetry Collector (${image})`, async (context) => {
  const { start, step, undo } = context;
  const name = `ph-live-${randomUUID()}`;
  undo(`the container ${name}`, () => docker("rm", "--force", name));
  await docker(
    ...["run", "--detach", "--name", name, "--publish", "127.0.0.1::4318"],
    ...["--env", `SETTINGS=${JSON.stringify(collector)}`],
    ...[image, "--config=env:SETTINGS"],
  );
  const address = await docker("port", name, "4318");
  const endpoint = `http://${address.split("\n")[0]}`;
  const until = async (words) => {
    let log;
    for (let i = 0; i < 60; i++) {
      log = await docker("logs", name);
      if (words.every((word) => log.includes(word))) return log;
      await delay(500);
    }
    const missing = words.filter((word) => !log.includes(word));
    throw Error(`The collector does not have ${missing}\n${log.slice(-3000)}`);
  };
  await until(["Everything is ready"]);
  const { url, log, stop } = await start({
    node: { dataDir: "server", examples: true },
    server: { port: 0 },
    telemetry: { endpoint, intervalMs: 1000, serviceName: "live-check" },
  });
  await graphql(
    url + "/graphql",
    'mutation{Sprint{createDocument(name:"private-title"){id}}}',
  );
  await step("The collector accepts the metrics", async () => {
    await until([
      "service.name: Str(live-check)",
      "Name: reactor.queue.jobs.completed",
      "Name: reactor.job.total.duration",
      "Name: http.server.request.duration",
    ]);
  });
  await stop();
  await step("The collector accepts the traces", async () => {
    const received = await until(["ResourceSpans", "Trace ID", "Span #0"]);
    assert(!received.includes("private-title"), "A title is in the telemetry");
    assert(!/\terror\t/.test(received), "The collector reports an error");
    assert(!/export.*(fail|error)/i.test(log()), log());
  });
});
