// One address for several servers, as a load balancer has it. Each request goes
// to a server that is chosen by chance, also on a connection that stays open.
import { once } from "node:events";
import { createServer, request as send } from "node:http";
import { connect } from "node:net";

/** `servers` gives the ports of the servers that run now, and `random` a number
 * from 0 to 1. */
export async function front(servers, random = Math.random) {
  /** Calls this with one port after the other until it returns true. */
  async function choose(use) {
    const left = [...servers()];
    while (left.length) {
      const [port] = left.splice(Math.floor(random() * left.length), 1);
      if (await use(port)) return true;
    }
    return false;
  }
  /** A connection to this port, or nothing if nobody listens there. */
  async function reach(port) {
    const socket = connect(port, "127.0.0.1");
    socket.setNoDelay(true);
    try {
      await once(socket, "connect");
      return socket;
    } catch {
      return undefined;
    }
  }
  const server = createServer((request, answer) => {
    request.on("error", () => {});
    answer.on("error", () => {});
    const refuse = (status, text) => {
      if (answer.headersSent) return answer.destroy();
      answer.writeHead(status, { "content-type": "text/plain" }).end(text);
    };
    choose(async (port) => {
      const socket = await reach(port);
      if (!socket) return false;
      const { method, url: path } = request;
      const headers = { ...request.headers, connection: "close" };
      const createConnection = () => socket;
      const sent = send({ method, path, headers, createConnection });
      // From here on nobody knows what the server did, so nothing is repeated.
      sent.on("error", () => refuse(502, "The server ended"));
      sent.on("response", (reply) => {
        const { connection: _, ...headers } = reply.headers;
        answer.writeHead(reply.statusCode, headers);
        reply.on("error", () => answer.destroy());
        reply.on("aborted", () => answer.destroy());
        reply.pipe(answer);
        answer.flushHeaders();
      });
      answer.on("close", () => sent.destroy());
      request.pipe(sent);
      return true;
    }).then((found) => found || refuse(503, "No server runs"));
  });
  // A web socket stays with one server until its end.
  server.on("upgrade", (request, socket, head) => {
    socket.on("error", () => {});
    choose(async (port) => {
      const peer = await reach(port);
      if (!peer) return false;
      const lines = [`${request.method} ${request.url} HTTP/1.1`];
      for (let n = 0; n < request.rawHeaders.length; n += 2)
        lines.push(request.rawHeaders.slice(n, n + 2).join(": "));
      peer.write([...lines, "", ""].join("\r\n"));
      peer.write(head);
      peer.on("error", () => {});
      peer.on("close", () => socket.destroy());
      socket.on("close", () => peer.destroy());
      peer.pipe(socket).pipe(peer);
      return true;
    }).then((found) => found || socket.destroy());
  });
  // Clients decide how long their connections stay.
  server.keepAliveTimeout = 0;
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    close() {
      server.closeAllConnections();
      server.close();
    },
  };
}
