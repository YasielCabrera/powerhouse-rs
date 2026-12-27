// The container of the companion: the program ph-extension-host with Node. Each
// server has an object of this class, and only the server can reach it.
import { DurableObject } from "cloudflare:workers";
import { dialer } from "../../ph-extensions/companion-host.mjs";
import * as log from "./log.mjs";

const PORT = 8788;
/** The server gives up a little later, so it gets the reason. */
const START = 14_000;
const TOKEN = "token";
const SILENT = Error("it does not answer");

export class Companion extends DurableObject {
  /** The container sleeps when nobody was connected for this time, in
   * milliseconds. A class that extends this one can change it. */
  sleepAfter = 5 * 60_000;
  #dial;
  #turn = Promise.resolve();
  /** The connections in a row that got no answer at all. */
  #silent = 0;

  get container() {
    return this.ctx.container;
  }

  /** Gives a connection to the program, and starts the container if it does not
   * run. */
  async #connect(protocol) {
    const { container } = this;
    if (!container)
      throw Error(
        'the class Companion has no container. Add it to "containers" in wrangler.jsonc',
      );
    // This object can have started again while its container ran on.
    this.#dial ??= await this.#dialer(await this.ctx.storage.get(TOKEN));
    const end = Date.now() + START;
    let reason = "it did not start";
    for (let starts = 0; Date.now() < end;) {
      if (!container.running) {
        // One that ends at once would do so for ever.
        if (starts++ === 2) break;
        await this.#start();
      }
      try {
        const socket = await this.#answer(this.#dial(protocol), end);
        await container.setInactivityTimeout(this.sleepAfter);
        this.#silent = 0;
        return socket;
      } catch (error) {
        reason = String(error?.message ?? error);
        // It has the token of another start, or it runs an earlier image.
        if ([401, 426].includes(error?.status)) await container.destroy();
        // One can need more time for its first start, but not for two.
        else if (error === SILENT && ++this.#silent > 1) {
          this.#silent = 0;
          await container.destroy();
        }
        // The program needs a moment until it listens.
        else await new Promise((go) => setTimeout(go, 100));
      }
    }
    throw Error(`the container of the companion does not answer: ${reason}`);
  }
  /** The next server must not wait for a program that hangs. */
  async #answer(socket, end) {
    let timer;
    const late = new Promise((_, fail) => {
      timer = setTimeout(() => fail(SILENT), end - Date.now());
    });
    try {
      return await Promise.race([socket, late]);
    } catch (error) {
      // Nobody uses it any more.
      if (error === SILENT)
        socket.then(
          (open) => open.close(),
          () => {},
        );
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }
  /** The token is new for each start, and leaves this object only for the
   * environment of the program. */
  async #start() {
    const bytes = crypto.getRandomValues(new Uint8Array(32));
    const token = [...bytes]
      .map((byte) => byte.toString(16).padStart(2, "0"))
      .join("");
    await this.ctx.storage.put(TOKEN, token);
    this.#dial = await this.#dialer(token);
    this.container.start({
      // `extensionNetwork` has the rules for the packages.
      enableInternet: true,
      env: {
        PH_EXTENSION_HOST_TOKEN: token,
        PH_EXTENSION_HOST_LISTEN: `0.0.0.0:${PORT}`,
      },
    });
    log.info("The container of the companion starts");
  }
  #dialer(token = "") {
    return dialer(this.container.getTcpPort(PORT), token);
  }

  /** The server opens a WebSocket with this. */
  async fetch(request) {
    const protocol = request.headers.get("sec-websocket-protocol");
    if (request.headers.get("upgrade") !== "websocket" || !protocol)
      return new Response("Open a WebSocket", { status: 426 });
    // Two at a time could start the container twice.
    const inner = this.#turn.then(() => this.#connect(protocol));
    this.#turn = inner.catch(() => {});
    let socket;
    try {
      socket = await inner;
    } catch (error) {
      return new Response(String(error?.message ?? error), { status: 503 });
    }
    const [client, server] = Object.values(new WebSocketPair());
    // While both are open, this object stays, and the container with it.
    server.accept();
    carry(server, socket);
    carry(socket, server);
    return new Response(null, {
      status: 101,
      webSocket: client,
      headers: { "sec-websocket-protocol": protocol },
    });
  }
}

function carry(from, to) {
  from.binaryType = "arraybuffer";
  const end = (code, reason) => {
    try {
      // Nobody can send the codes for an end without a word.
      if (code === 1005 || code === 1006) to.close(1011, "the other side left");
      else to.close(code, reason);
    } catch {
      // It has ended already.
    }
  };
  from.addEventListener("message", ({ data }) => {
    try {
      to.send(data);
    } catch {
      end(1011, "the other side left");
    }
  });
  from.addEventListener("close", ({ code, reason }) => end(code, reason));
  from.addEventListener("error", () => end(1011, "the connection broke"));
}
