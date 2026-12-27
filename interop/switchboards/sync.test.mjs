// The sync protocol, between two servers and with single requests.
import assert from "node:assert/strict";
import { OPEN, until } from "../target.mjs";

const TOUCH = `mutation ($input: TouchChannelInput!) {
  touchChannel(input: $input) { success ackOrdinal }
}`;
const POLL = `query ($channel: String!) {
  pollSyncEnvelopes(channelId: $channel, outboxAck: 0, outboxLatest: 0) {
    ackOrdinal
  }
}`;
const SYNC = { path: "/graphql/r" };
const code = ({ errors }) => errors?.[0].extensions?.code;

export const tests = [
  [
    "Two servers keep a drive equal",
    { own: true },
    async ({ start }) => {
      const office = await start(OPEN);
      const parent = await office.drive();
      const id = await office.create({ parent });
      await office.edit(id, "From the office");
      const url = office.url + "/graphql/r";
      const peers = [{ id: "office", url, drive: parent, intervalMs: 100 }];
      const home = await start({ ...OPEN, peers });
      const has = (server, name) => async () => {
        const read = server.read(id).catch(() => undefined);
        return (await read)?.name === name;
      };
      await until("the document", has(home, "From the office"));
      await home.edit(id, "From home");
      await until("the edit from home", has(office, "From home"));
      // Both write before they hear of the other edit.
      await Promise.all([office.edit(id, "One"), home.edit(id, "Two")]);
      await until("equal documents", async () => {
        const [a, b] = await Promise.all([office.names(id), home.names(id)]);
        return a.length === 4 && String(a) === String(b);
      });
      const hashes = [office, home].map(async (server) => {
        const query = `query ($id: String!) {
        documentOperations(filter: { documentId: $id, scopes: ["global"] }) {
          items { index skip hash action { id } }
        }
      }`;
        return (await server.query(query, { id })).documentOperations.items.at(
          -1,
        );
      });
      const [last, same] = await Promise.all(hashes);
      assert.deepEqual(
        [last.hash, last.action.id],
        [same.hash, same.action.id],
      );
    },
  ],
  [
    "A channel belongs to its account",
    { own: true },
    async ({ server }) => {
      const drive = await server.drive();
      const channel = `test-${drive}`;
      const input = {
        id: channel,
        name: "Test",
        collectionId: `drive.main.${drive}`,
        filter: { documentId: [], scope: [], branch: "main" },
        sinceTimestampUtcMs: "0",
      };
      const { touchChannel } = await server.query(TOUCH, { input }, SYNC);
      assert.deepEqual(touchChannel, { success: true, ackOrdinal: 0 });
      const { pollSyncEnvelopes } = await server.query(POLL, { channel }, SYNC);
      assert.equal(pollSyncEnvelopes.ackOrdinal, 0);

      // Another account may not even use it if it can read the drive.
      const { second } = server.people;
      await server.query(
        `mutation { grantDocumentPermission(documentIdOrSlug: "${drive}", userAddress: "${second.address}", permission: READ) { permission } }`,
      );
      const other = {
        ...SYNC,
        headers: { authorization: await second.token() },
      };
      assert.equal(
        code(await server.ask(POLL, { channel }, other)),
        "ChannelOwnerMismatchError",
      );
      assert.equal(
        code(await server.ask(TOUCH, { input }, other)),
        "ChannelOwnerMismatchError",
      );
      const missing = await server.ask(POLL, { channel: "nothing" }, SYNC);
      assert.match(missing.errors[0].message, /[Cc]hannel/);
    },
  ],
];
