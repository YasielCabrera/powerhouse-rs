import assert from "node:assert/strict";
import { test } from "node:test";
import { problems } from "./links.mjs";

const files = {
  "README.md": [
    "[a](docs/a.md#two-words) [folder](docs/) [site](https://example.org/x.md)",
    '![b](docs/no.png "Title")',
    "[c](docs/a.md#gone)",
    "`[code](gone.md)`",
    "[d]: docs/gone.md",
    "[^1]: Text <!-- [e](gone.md) -->",
    "[f](/docs/a.md) [g](<docs/a b.md> 'Title') [h](docs/%.md)",
  ],
  "docs/a.md": [
    "# Two words",
    "## The `--flag` of [a link](../README.md), and more_",
    "## Two words",
    "``` in a line ```",
    "- ```sh",
    "# A comment",
    "[code](gone.md)",
    "```",
    '<a id="own"></a>',
    "[1](#two-words-1) [2](#the---flag-of-a-link-and-more_) [3](#own)",
    "## The _last_ one",
    "[7](#the-last-one)",
    "[4](#a-comment) [5](../../outside.md) [6](../src/lib.rs#L4)",
  ],
};
const known = new Set([...Object.keys(files), "docs", "src/lib.rs"]);

test("each link needs its file and its heading", () => {
  const read = (path) => files[path].join("\r\n");
  assert.deepEqual(problems(Object.keys(files), known, read), [
    "README.md:2: there is no docs/no.png",
    "README.md:3: there is no heading docs/a.md#gone",
    "README.md:5: there is no docs/gone.md",
    "README.md:7: there is no docs/a b.md",
    "README.md:7: there is no docs/%.md",
    "docs/a.md:13: there is no heading #a-comment",
    "docs/a.md:13: there is no ../../outside.md",
  ]);
});
