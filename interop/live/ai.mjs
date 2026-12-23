// The assistant gateway with a real OpenRouter account. It sends two short
// questions, which cost less than a cent with a small model.
import assert from "node:assert/strict";
import { access, live } from "./live.mjs";

const env = access({
  needs: ["PH_LIVE_OPENROUTER_API_KEY", "PH_LIVE_OPENROUTER_MODEL"],
  optional: ["PH_LIVE_OPENROUTER_URL"],
  secret: ["PH_LIVE_OPENROUTER_API_KEY"],
});

await live("AI provider (OpenRouter)", async ({ start, step }) => {
  const { url, log } = await start({
    node: { dataDir: "server" },
    server: { port: 0 },
    ai: {
      defaultModel: env.PH_LIVE_OPENROUTER_MODEL,
      maxOutputTokens: 64,
      allowWithoutAuth: true,
      appTitle: "Gateway check",
      appUrl: "https://example.org",
      ...(env.PH_LIVE_OPENROUTER_URL
        ? { upstreamUrl: env.PH_LIVE_OPENROUTER_URL }
        : {}),
    },
  });
  const call = async (method, path, body) => {
    const response = await fetch(
      `${url}/api/@powerhousedao/switchboard/ai/${path}`,
      {
        method,
        ...(body
          ? {
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }
          : {}),
        signal: AbortSignal.timeout(120000),
      },
    );
    return { status: response.status, text: await response.text() };
  };
  const accepted = async (...args) => {
    const { status, text } = await call(...args);
    assert.equal(status, 200, text);
    return text;
  };
  const messages = [{ role: "user", content: "Answer with the word ready." }];
  await step("The provider refuses a wrong key", async () => {
    const { status, text } = await call("PUT", "key", { value: "sk-wrong" });
    assert.equal(status, 400, text);
    assert.match(text, /invalid_key/);
  });
  await step("The provider accepts the key", async () => {
    const saved = await accepted("PUT", "key", {
      value: env.PH_LIVE_OPENROUTER_API_KEY,
    });
    assert(!saved.includes(env.PH_LIVE_OPENROUTER_API_KEY));
    assert.equal(JSON.parse(saved).configured, true);
  });
  await step("The provider has the model", async () => {
    await accepted("PUT", "model", { model: env.PH_LIVE_OPENROUTER_MODEL });
    const { status } = await call("PUT", "model", { model: "no/such-model" });
    assert.equal(status, 400);
  });
  await step("The model answers", async () => {
    const answer = JSON.parse(
      await accepted("POST", "v1/chat/completions", { messages }),
    );
    assert(answer.choices[0].message);
  });
  await step("The model answers in parts", async () => {
    const stream = await accepted("POST", "v1/chat/completions", {
      messages,
      stream: true,
    });
    assert.match(stream, /^data: /m);
    assert.match(stream, /\[DONE\]/);
  });
  await step("The key is gone after its removal", async () => {
    assert.equal(JSON.parse(await accepted("DELETE", "key")).configured, false);
    assert.equal(
      (await call("POST", "v1/chat/completions", { messages })).status,
      503,
    );
    assert(!log().includes(env.PH_LIVE_OPENROUTER_API_KEY));
  });
});
