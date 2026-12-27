// Packages as archives, as an administrator uploads them to a server.
import { createHash } from "node:crypto";

export const sha256 = (bytes) =>
  createHash("sha256").update(bytes).digest("hex");
/** JSON with sorted names, as RFC 8785 says. */
function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join()}]`;
  if (!value || typeof value !== "object") return JSON.stringify(value);
  const names = Object.keys(value).sort();
  const fields = names.map(
    (n) => `${JSON.stringify(n)}:${canonical(value[n])}`,
  );
  return `{${fields.join()}}`;
}
function entry(path, bytes) {
  const header = Buffer.alloc(512);
  const put = (at, text) => header.write(text, at, "latin1");
  put(0, path);
  put(100, "0000644");
  put(108, "0000000");
  put(116, "0000000");
  put(124, bytes.length.toString(8).padStart(11, "0"));
  put(136, "00000000000");
  put(148, "        ");
  put(156, "0");
  put(257, "ustar\0" + "00");
  const sum = header.reduce((sum, byte) => sum + byte, 0);
  put(148, sum.toString(8).padStart(6, "0") + "\0 ");
  const rest = Buffer.alloc((512 - (bytes.length % 512)) % 512);
  return [header, bytes, rest];
}
/**
 * The archive, the files and the digest of a package with these contents, from
 * the format in docs/packages.md and without a line of the Rust code.
 */
export function archive(name, contents, { models = [], extensions = [] }) {
  const paths = Object.entries(contents);
  const text = canonical({
    formatVersion: 1,
    hostApi: 1,
    name,
    artifacts: paths.map(([path, bytes]) => ({ path, sha256: sha256(bytes) })),
    requires: [],
    models,
    extensions,
  });
  const files = [["powerhouse.json", Buffer.from(text)], ...paths];
  const bytes = Buffer.concat([
    ...files.flatMap(([path, bytes]) => entry(path, Buffer.from(bytes))),
    Buffer.alloc(1024),
  ]);
  return { name, digest: sha256(text), files, bytes, extensions };
}
