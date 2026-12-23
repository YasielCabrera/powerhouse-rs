// Sign in through a real Renown service with a real wallet, and edit a document
// that only this account may read. You approve the app key in a browser.
import assert from "node:assert/strict";
import { access, graphql, live, say } from "./live.mjs";

const { PH_LIVE_RENOWN_URL: renown } = access({
  needs: ["PH_LIVE_RENOWN_URL"],
});

await live("Renown", async ({ ph, json, start, step }) => {
  const client = ["--data-dir", "client"];
  let address;
  await step("A person signs in with a wallet", async () => {
    let shown = false;
    const answer = await json(
      [...client, "login", "--no-browser", "--renown-url", renown],
      {
        onError: (text) => {
          const page = /^ *(https?:\S+)$/m.exec(text);
          if (!page || shown) return;
          shown = true;
          say(`Open this page and approve the app key:\n\n  ${page[1]}\n`);
        },
      },
    );
    assert.equal(answer.mode, "wallet");
    address = answer.account.address;
  });
  if (!address) return;
  const server = (...args) => json(["--data-dir", "server", ...args]);
  const doc = (await server("document", "create", "lab/sprint", "Plan")).header
    .id;
  const { url, stop } = await start({
    node: {
      dataDir: "server",
      examples: true,
      renown: { source: "rest", url: renown },
    },
    server: { port: 0 },
    authorization: {
      policy: "ADMIN_ONLY",
      admins: [address],
      requireAuthenticatedCaller: true,
    },
  });
  const token = (
    await ph([...client, "access-token", "--expiry", "1h"])
  ).trim();
  const read = async (bearer) => {
    const query =
      "query($id:String!){document(idOrSlug:$id){document{name state}}}";
    const data = await graphql(url + "/graphql/r", query, { id: doc }, bearer);
    return data.document.document;
  };
  await step("Renown confirms the account to the server", async () => {
    assert.equal((await read(token)).name, "Plan");
  });
  await step("The document stays closed without the sign-in", async () => {
    await assert.rejects(read());
    await assert.rejects(read(token.slice(0, -4) + "AAAA"));
  });
  await step("The account edits the document", async () => {
    await graphql(
      url + "/graphql/r",
      "mutation($id:String!,$name:String!){renameDocument(documentIdOrSlug:$id,name:$name){id}}",
      { id: doc, name: "Edited plan" },
      token,
    );
    assert.equal((await read(token)).name, "Edited plan");
  });
  await stop();
  await ph([...client, "logout"]);
  say("The app key stays approved. Remove it in your profile at Renown.");
});
