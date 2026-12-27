// The webhook of a workflow, and its run after the answer.
import assert from "node:assert/strict";
import { until } from "../target.mjs";

export const tests = [
  [
    "A delivery starts one run",
    { own: true },
    async ({ server }) => {
      const { workflowRuntime } = await server.query(
        `{ workflowRuntime { webhookEndpoint(workflowId: "hook") { url } } }`,
      );
      const { pathname } = new URL(workflowRuntime.webhookEndpoint.url);
      // The sender has no account.
      const send = async (path, body, init) => {
        const headers = {
          authorization: undefined,
          "content-type": "application/json",
        };
        const answer = await server.fetch(path, {
          method: "POST",
          headers,
          body,
          ...init,
        });
        return answer.status;
      };
      assert.equal(await send(pathname, '{"id":"1"}'), 202);
      // The same event again, and another one.
      assert.equal(await send(pathname, '{"id":"1"}'), 200);
      assert.equal(await send(pathname, '{"id":"2"}'), 202);
      assert.equal(await send(pathname.slice(0, -4) + "0000", "{}"), 401);
      const runs = async () =>
        (
          await server.query(
            '{ workflowRuntime { runs(workflowId: "hook") { status } } }',
          )
        ).workflowRuntime.runs;
      await until("the end of both runs", async () => {
        return (await runs()).every(({ status }) => status === "SUCCEEDED");
      });
      assert.equal((await runs()).length, 2);
    },
  ],
];
