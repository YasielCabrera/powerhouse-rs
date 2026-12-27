// What the Worker in front keeps, with a false platform. workerd cannot show
// two versions of a deployment at once, nor a failure of its static files.
import assert from "node:assert/strict";
import { test } from "node:test";

const settings = { server: { publicUrl: "https://docs.test", connect: {} } };
settings.server.connect.bundle = "site.zip";
const page = { text: "<p>Connect</p>", mime: "text/html", etag: 'W/"1"' };
const site = {
  ...{ settings: "new", base: "/", reserved: [], drives: true },
  pages: { "index.html": page },
};
const log = console.log;

/** A new isolate, whose static files answer with these statuses first. */
let isolates = 0;
async function isolate(...statuses) {
  const { answer } = await import(`./site.mjs?${++isolates}`);
  const env = {
    PH_CONFIG: settings,
    PH_RENOWN_PRIVATE_KEY: "key",
    ASSETS: {
      fetch: async () =>
        new Response(JSON.stringify(site), { status: statuses.shift() ?? 200 }),
    },
  };
  return async (path, configuration) => {
    const request = new Request("https://docs.test" + path, {
      headers: { accept: "text/html" },
    });
    console.log = () => {};
    try {
      return await (await answer(request, env, "one", configuration))?.text();
    } finally {
      console.log = log;
    }
  };
}

test("the configuration of an older object is not kept", async () => {
  const ask = await isolate();
  const versions = ["old", "new", "new"];
  const configuration = async () => {
    const settings = versions.shift();
    return { settings, page: { ...page, text: `${settings} ids` } };
  };
  const answers = [];
  for (let n = 0; n < 3; n++)
    answers.push(await ask("/powerhouse.config.json", configuration));
  assert.deepEqual(answers, ["old ids", "new ids", "new ids"]);
  assert.deepEqual(versions, ["new"], "the ids are asked for again");
});

test("a failure of the static files does not remove the site", async () => {
  const ask = await isolate(500);
  await assert.rejects(ask("/"), /status 500/);
  assert.equal(await ask("/"), page.text);
});
