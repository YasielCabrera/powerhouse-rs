#!/usr/bin/env node
// Every relative link of a Markdown file must lead to a file of the repository,
// and to a heading that is there. It reads nothing from the network.
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { posix } from "node:path";
import { fileURLToPath } from "node:url";

/** The text without code, which can look like a link. The lines stay. */
export function prose(text) {
  let fence;
  const lines = text.split(/\r?\n/).map((line) => {
    const [, mark, rest] =
      /^[\s>]*(?:(?:[-*+]|\d+[.)])\s+)?(`{3,}(?!.*`)|~{3,})(.*)$/.exec(line) ??
      [];
    if (fence) {
      // The end has at least as many marks as the start, and no other text.
      if (mark?.startsWith(fence) && !rest.trim()) fence = undefined;
      return "";
    }
    if (!mark) return line;
    fence = mark;
    return "";
  });
  // Neither is there a link in a comment.
  return lines
    .join("\n")
    .replace(/<!--[^]*?-->/g, (comment) => comment.replace(/[^\n]/g, ""));
}
const uncoded = (text) => text.replace(/(`+)(?!`).*?[^`]\1(?!`)/g, "``");

/** The names that GitHub gives to the headings, and the ones of HTML tags. */
export function anchors(text) {
  const found = new Set();
  const seen = new Map();
  for (const [, heading] of text.matchAll(
    /^ {0,3}#{1,6}[ \t]+(.+?)[ \t#]*$/gm,
  )) {
    const name = heading
      .replace(/!?\[([^\]]*)\]\([^)]*\)/g, "$1")
      .replace(/(?<![\p{L}\p{N}_])_([^_]+)_(?![\p{L}\p{N}_])/gu, "$1")
      .toLowerCase()
      .replace(/[^\p{L}\p{M}\p{N}\p{Pc}\- ]/gu, "")
      .replaceAll(" ", "-");
    const times = seen.get(name) ?? 0;
    seen.set(name, times + 1);
    found.add(times ? `${name}-${times}` : name);
  }
  for (const [, name] of text.matchAll(/<[a-z][^>]*\s(?:id|name)="([^"]+)"/g))
    found.add(name);
  return found;
}

/** The links with the number of their line. */
export function links(text) {
  const found = [];
  text.split("\n").forEach((line, index) => {
    const plain = uncoded(line);
    const targets = [
      ...plain.matchAll(
        /\]\(\s*(<[^>]+>|[^\s)]+)(?:\s+(?:"[^"]*"|'[^']*'))?\s*\)/g,
      ),
      ...plain.matchAll(/^ {0,3}\[(?!\^)[^\]]+\]:\s*(<[^>]+>|\S+)/g),
      ...plain.matchAll(/<(?:a|img)\s[^>]*(?:href|src)="([^"]+)"/g),
    ];
    for (const [, target] of targets)
      found.push([index + 1, target.replace(/^<(.*)>$/, "$1")]);
  });
  return found;
}

/** A text with a wrong escape stays, and then leads to nothing. */
function decoded(text) {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
}

/** What is wrong with the links of `files`. `known` has every path of the
 * repository, and `read` gives the text of a file. */
export function problems(files, known, read) {
  const texts = new Map();
  const text = (path) => {
    if (!texts.has(path)) texts.set(path, prose(read(path)));
    return texts.get(path);
  };
  const names = new Map();
  const headings = (path) => {
    if (!names.has(path)) names.set(path, anchors(text(path)));
    return names.get(path);
  };
  const found = [];
  for (const file of files)
    for (const [line, target] of links(text(file))) {
      // Another site.
      if (/^([a-z][a-z0-9+.-]*:|\/\/)/i.test(target)) continue;
      const [path, heading] = target.split("#").map(decoded);
      // A slash at the start is the root of the repository.
      const folder = path.startsWith("/") ? "." : posix.dirname(file);
      const to = path
        ? posix.join(folder, path.split("?")[0]).replace(/\/$/, "")
        : file;
      if (!known.has(to)) found.push(`${file}:${line}: there is no ${target}`);
      // Another kind of file has lines and no headings.
      else if (heading && to.endsWith(".md") && !headings(to).has(heading))
        found.push(`${file}:${line}: there is no heading ${target}`);
    }
  return found;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  process.chdir(fileURLToPath(new URL("../", import.meta.url)));
  const list = ["ls-files", "-z", "--cached", "--others", "--exclude-standard"];
  const paths = execFileSync("git", list, { maxBuffer: 2 ** 26 })
    .toString()
    .split("\0")
    .filter(Boolean);
  // The folders too, because a link can lead to one.
  const all = new Set(["."]);
  for (let path of paths)
    for (; !all.has(path); path = posix.dirname(path)) all.add(path);
  // Git also names a file that somebody deleted and did not commit yet.
  const known = { has: (path) => all.has(path) && existsSync(path) };
  const files = paths.filter((path) => path.endsWith(".md") && known.has(path));
  const wrong = problems(files, known, (path) => readFileSync(path, "utf8"));
  for (const problem of wrong) console.error(problem);
  if (wrong.length) process.exit(1);
  console.log(`The links of ${files.length} Markdown files are good.`);
}
