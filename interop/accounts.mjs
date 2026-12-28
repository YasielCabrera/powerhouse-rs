// A thread with a service that confirms the credentials of two accounts, for
// target.mjs. A server waits five seconds for it. The thread of the tests can
// stand still for longer, while it loads a library or starts a database.
import { createServer } from "node:http";
import { parentPort, workerData } from "node:worker_threads";

const { first, second, flags } = workerData;
const server = createServer({ keepAliveTimeout: 0 }, (request, answer) => {
  const asked = new URL(request.url, "http://x").searchParams.get("address");
  const found =
    second.address.toLowerCase() === asked?.toLowerCase() ? second : first;
  const gone = found === first && Atomics.load(flags, 0) === 1;
  answer.writeHead(gone ? 404 : 200, { "content-type": "application/json" });
  const { credential } = found;
  answer.end(JSON.stringify(gone ? {} : { credential }));
});
server.listen(0, "127.0.0.1", () =>
  parentPort.postMessage(`http://127.0.0.1:${server.address().port}`),
);
