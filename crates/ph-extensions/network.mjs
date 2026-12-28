// What the code of a package can reach from a process.
import net, { isIP, BlockList } from "node:net";
import dns from "node:dns";
import dgram from "node:dgram";
import nodeModule from "node:module";
import tls from "node:tls";

const denied = (host, why) =>
  Object.assign(new Error(`Egress denied: ${why}`), {
    name: "EgressDeniedError",
    code: "EGRESS_DENIED",
    host,
  });
/** The options and the callback of `Socket.prototype.connect`. */
function target(args) {
  const list = Array.isArray(args[0]) ? args[0] : args;
  const callback = list.findLast((v) => typeof v === "function");
  const first = list[0];
  if (first !== null && typeof first === "object")
    return [{ ...first }, callback];
  if (typeof first === "string" && Number.isNaN(Number(first)))
    return [{ path: first }, callback];
  const host = typeof list[1] === "string" ? { host: list[1] } : {};
  return [{ port: first, ...host }, callback];
}

/** The exports of a package share the sockets of their process. `own` has the
 * local sockets of the server. */
const network = (globalThis[Symbol.for("powerhouse.network")] ??= {
  limited: false,
  own: new Set(),
});
/** Only these hosts, for all exports in this process. `Hosts` of
 * src/network.rs has the same rule. It stops requests, and not code that wants
 * to get around it: that can start another process. */
function limitHosts(names) {
  // All of them have the same list.
  if (network.limited) return;
  network.limited = true;
  const allows = (host) => {
    host = host.replace(/\.$/, "").toLowerCase();
    return names.some((name) =>
      name.startsWith("*")
        ? host.length >= name.length && host.endsWith(name.slice(1))
        : host === name,
    );
  };
  // The operator gave the package its database.
  const uri = process.env.PH_EXTENSION_DATABASE_URL;
  const url = uri && new URL(uri);
  const database =
    url && decodeURIComponent(url.searchParams.get("host") ?? url.hostname);
  const connect = Socket.prototype.connect;
  Socket.prototype.connect = function (...args) {
    const [{ host = "localhost", path }] = target(args);
    const permitted = path
      ? network.own.has(path) || (database && path.startsWith(database + "/"))
      : host === database || allows(host);
    if (permitted) return connect.apply(this, args);
    const what = path ? "local sockets" : `the host ${host}`;
    process.nextTick(() =>
      this.destroy(
        denied(host, `extensionNetwork does not permit ${what} to the package`),
      ),
    );
    return this;
  };
  dgram.Socket.prototype.send = () => {
    throw denied("", "extensionNetwork does not permit UDP to the package");
  };
}

// Workflow input can name any URL. Refuse addresses inside the deployment
// unless the operator lists them. A name is checked after it resolves, on the
// connection that uses it, so a second lookup can't answer differently.
const internal = new BlockList();
for (const [address, bits] of [
  ["0.0.0.0", 8],
  ["10.0.0.0", 8],
  ["100.64.0.0", 10],
  ["127.0.0.0", 8],
  ["169.254.0.0", 16],
  ["172.16.0.0", 12],
  ["192.0.0.0", 24],
  ["192.0.2.0", 24],
  ["192.88.99.0", 24],
  ["192.168.0.0", 16],
  ["198.18.0.0", 15],
  ["198.51.100.0", 24],
  ["203.0.113.0", 24],
  ["224.0.0.0", 3],
])
  internal.addSubnet(address, bits, "ipv4");
// Global unicast IPv6 is 2000::/3. Everything outside it is refused below,
// along with ranges that embed or tunnel an IPv4 address.
const unicast = new BlockList();
unicast.addSubnet("2000::", 3, "ipv6");
for (const [address, bits] of [
  ["2001::", 23],
  ["2001:db8::", 32],
  ["2002::", 16],
  ["3fff::", 20],
])
  internal.addSubnet(address, bits, "ipv6");
function guardNetwork(allowed) {
  const extra = new BlockList();
  for (const entry of allowed) {
    const [address, bits] = entry.split("/");
    const family = isIP(address);
    if (!family) throw new Error(`Invalid address ${entry} in allowAddresses`);
    extra.addSubnet(
      address,
      Number(bits ?? (family === 6 ? 128 : 32)),
      "ipv" + family,
    );
  }
  const permitted = (address) => {
    const mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/i.exec(address)?.[1];
    const ip = mapped ?? address.split("%")[0];
    const family = isIP(ip);
    if (!family) return false;
    if (extra.check(ip, "ipv" + family)) return true;
    return (
      !internal.check(ip, "ipv" + family) &&
      (family === 4 || unicast.check(ip, "ipv6"))
    );
  };
  const lookup = dns.lookup;
  const connect = Socket.prototype.connect;
  const seal = (target, name, value) =>
    Object.defineProperty(target, name, {
      value,
      writable: false,
      configurable: false,
    });
  seal(Socket.prototype, "connect", function (...args) {
    const [options, callback] = target(args);
    const host = options.host ?? "localhost";
    const refuse = (why) => {
      process.nextTick(() => this.destroy(denied(host, why)));
      return this;
    };
    if (options.path) return refuse("local sockets are not permitted");
    if (isIP(host)) {
      if (!permitted(host)) return refuse(`address ${host} is not permitted`);
    } else {
      options.host = host;
      options.lookup = (name, settings, done) =>
        lookup(name, { ...settings, all: true }, (error, found) => {
          if (error) return done(error);
          const usable = found.filter((entry) => permitted(entry.address));
          if (!usable.length)
            return done(
              denied(
                host,
                `host "${host}" resolves to an address that is not permitted`,
              ),
            );
          if (settings.all) done(null, usable);
          else done(null, usable[0].address, usable[0].family);
        });
    }
    return connect.call(this, options, callback);
  });
  // One piece must not switch certificate checks off for the others.
  const secure = tls.connect;
  seal(tls, "connect", (...args) => {
    delete process.env.NODE_TLS_REJECT_UNAUTHORIZED;
    return secure(...args);
  });
  // The work of a piece is HTTP, and its deliveries come through the server.
  // Each refusal arrives as Node reports such a failure.
  const later = (emitter, error, callback) =>
    process.nextTick(() => {
      if (typeof callback === "function") callback(error);
      else emitter.emit("error", error);
    });
  seal(dgram.Socket.prototype, "send", function (...args) {
    const host = args.slice(1).find((arg) => typeof arg === "string") ?? "";
    const to = host || "the requested address";
    later(this, denied(host, `UDP to "${to}" is not permitted`), args.at(-1));
  });
  seal(dgram.Socket.prototype, "bind", function () {
    later(this, denied("", "binding a UDP socket is not permitted"));
    return this;
  });
  seal(net.Server.prototype, "listen", function () {
    later(this, denied("", "listening for connections is not permitted"));
    return this;
  });
  // These ask a DNS server themselves. `dns.lookup` asks the system, and each
  // connection checks its answer.
  for (const [target, promised] of [
    [dns, false],
    [dns.Resolver.prototype, false],
    [dns.promises, true],
    [dns.promises.Resolver.prototype, true],
  ])
    for (const method of Object.keys(target).filter((name) =>
      /^(resolve|reverse)/.test(name),
    ))
      seal(target, method, (...args) => {
        const name = typeof args[0] === "string" ? args[0] : "";
        const error = denied(
          name,
          `DNS ${method}("${name}") is not permitted; use a hostname in a request instead`,
        );
        if (promised) return Promise.reject(error);
        const callback = args.at(-1);
        if (typeof callback !== "function") throw error;
        process.nextTick(callback, error);
      });
  // Modules that import these functions by name get them, too.
  nodeModule.syncBuiltinESMExports();
}
