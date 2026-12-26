// Work that ends the whole program each time that it runs. The server has to
// find it without a request, and then do everything else again.
//   node crates/ph-worker/tests/loop.mjs
import assert from "node:assert/strict";
import {
  check,
  finish,
  LATER,
  OPEN,
  rename,
  renown,
  until,
} from "./harness.mjs";

/** The edit of entry.mjs that traps when its result is stored. */
const POISON = "Ends the program";
const CRASHES = `{ inspection { crashes {
  careful starts setAside { kind name documentId reason }
} } }`;
const starts = (host) => host.server.log().split("start\n").length - 1;

await renown(async (url, address, authorization) => {
  const settings = {
    ...OPEN,
    node: { ...OPEN.node, renown: { source: "rest", url } },
    authorization: { policy: "ADMIN_ONLY", admins: [address] },
  };
  const job = check("A job that ends the program", settings, async (host) => {
    host.headers = { authorization };
    host.secrets.TEST_BUSY = "yes";
    await host.restart();
    const [bad, good] = [await host.create(), await host.create()];
    const { mutateDocumentAsync: job } = await host.query(LATER, {
      id: bad,
      actions: rename(POISON),
    });
    await until("the job", () => /disk is busy/.test(host.server.log()));
    delete host.secrets.TEST_BUSY;
    await host.restart();
    // Nothing opens the object after a kill if no alarm is set. This request
    // does, and the alarm does everything after it.
    assert.equal((await host.fetch("/ready")).status, 503);
    await until("the end of the loop", () =>
      /set aside/.test(host.server.log()),
    );
    const ended = host.server.log().split("The server ended: ").length - 1;
    assert(ended <= 5, `the job began ${ended} times`);
    const status = `query ($job: String!) {
    jobStatus(jobId: $job) { status error }
  }`;
    const { jobStatus } = await host.query(status, { job });
    assert.equal(jobStatus.status, "FAILED");
    assert.match(jobStatus.error, /ended the server/);
    await host.edit(good, "Still here");
    await host.edit(bad, "Again");
    assert.deepEqual(await host.names(bad), ["Again"]);
    const { crashes } = (await host.query(CRASHES)).inspection;
    assert.equal(crashes.setAside.length, 1);
    const [aside] = crashes.setAside;
    assert.deepEqual([aside.kind, aside.name], ["job", job]);
    assert.equal(aside.documentId, bad);
    assert.match(aside.reason, /unreachable|RuntimeError/);
    const ready = async () => !(await host.text("/ready")).includes("careful");
    await until("the end of the careful mode", ready);
    return `${ended} ends, ${starts(host)} starts`;
  });

  const duties = ["trap", "fill"].map((name) =>
    check(
      `A duty with a ${name} that ends the program`,
      settings,
      async (host) => {
        host.headers = { authorization };
        host.secrets.TEST_DUTIES = `${name} often`;
        host.secrets.TEST_ALARM = "1000";
        await host.restart();
        const id = await host.create().catch(() => undefined);
        const log = () => host.server.log();
        await until("the end of the loop", () => /set aside/.test(log()));
        const runs = () => log().split(`${name} ran\n`).length - 1;
        const before = runs();
        assert(before <= 5, `the duty ran ${before} times`);
        await until("the other duty", () => /often ran/.test(log()));
        await host.edit(id ?? (await host.create()), "Works");
        const { crashes } = (await host.query(CRASHES)).inspection;
        assert.equal(crashes.setAside[0].name, `test/${name}`);
        assert.equal(runs(), before);
        return `${before} runs`;
      },
    ),
  );
  await Promise.all([job, ...duties]);
});
finish();
