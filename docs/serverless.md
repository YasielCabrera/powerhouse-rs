# Choose where a server runs, and start one in a Worker

A Switchboard is one program with three ways to run it. This page helps you to choose. Then it leads you through a server in a Cloudflare Worker, from the first start to the daily work. The [Worker guide](worker.md) has all the details of that one.

| Name on this page | What it is | Guide |
| --- | --- | --- |
| Native server | One process on your own computer, on a rented machine or in a container | [Operations](operations.md), [deployment](deployment.md) |
| Fleet | Several copies of the same program with one PostgreSQL database, on your own machines, Vercel or Cloud Run | [Several servers with one store](operations.md#several-servers-with-one-store) |
| Worker | The same server as WebAssembly in a Cloudflare Durable Object, or in several | This page |

## What nobody has tried yet

**The Worker has never run on a real account.** All tests use `workerd`, the open source runtime of Cloudflare Workers, on one computer. It is not ready for production. These points are only tested on that computer, or taken from the documentation of the platform:

- the time of a start, and the speed of the storage
- the limit for the memory, and what the platform does when an object reaches it
- when an object sleeps, and what the platform counts and charges
- how large the body of a request can be
- the way back to an earlier moment of the database, which `workerd` does not have
- Hyperdrive, the pool for connections to PostgreSQL

The projects for Vercel, Cloud Run and Fly.io were never deployed to a real account either. Begin with data that you can lose, and [make backups](#the-daily-work).

## Choose a host

Take a **native server** if you have a machine that always runs. It has the fewest limits. Take a **fleet** if the server must go on when one machine fails, or if your platform starts and stops containers by itself. Take a **Worker** if you want no machine at all and your documents are small.

A project of `ph-rs cloud init --platform fly` is one native server on one machine with a volume, and not a fleet.

| | Native server | Fleet | Worker |
| --- | --- | --- | --- |
| Documents | SQLite in a folder, PostgreSQL, or a Hypercore | PostgreSQL only | The SQLite database of the object, with at most 10 GB. [Up to 32 objects](worker.md#several-objects) can be one server. Old operations [move into a bucket](worker.md#old-operations) |
| One request | 50 MiB. [You can change it](operations.md#request-limits) | The same. Vercel takes only 4.5 MB, and Cloud Run 32 MiB | 4 MiB. [You can change it](worker.md#limits), but the memory is small. A push of a sync client can have [50 MiB](worker.md#large-pushes) |
| One document | No limit, unless you set one | The same | [4 MiB](worker.md#memory), counted with more than its text. You can change it, but the memory of an object is small |
| Time | 60 seconds for a request, [which you can change](operations.md#request-limits), and at most a day for a step of a workflow | The same. A connection ends after 800 seconds on Vercel and an hour on Cloud Run | 60 seconds for a request, which you can change too. The platform also ends one that computes for 5 minutes. A step has [10 minutes](worker.md#workflows) |
| Code of packages | In processes of Node | The same, in each copy that needs it | In [isolates of the platform](worker.md#code-of-packages). Code that needs Node runs only with [a companion](worker.md#code-that-needs-node), which is a container |
| New packages | [Approve them](packages.md#add-a-published-package-to-a-server) on the computer of the server | Bring them with the image. A copy that starts later has to load the others from their registry | [`ph-rs install --url`](worker.md#install-a-package) sends them to the running server |
| Tables of packages | PostgreSQL, or a folder | PostgreSQL | [PostgreSQL outside of the platform](worker.md#tables-of-packages) |
| Sync with other servers | Asks each peer every 2 seconds | The same, from one copy at a time | The same after a change. A quiet peer waits [up to a minute](worker.md#other-switchboards) |
| Workflows | Run in the server | Run in one copy at a time. If all copies can stop, a timer has to [call the server](operations.md#separate-the-requests-from-the-background-work) | [An alarm](worker.md#the-alarm) wakes the object for them |
| Search | Finds the documents of the whole server | The same | The same. With several objects, the first one [asks the others](worker.md#what-a-client-has-to-do) |
| Files | A folder or an S3 bucket | An S3 bucket only | An R2 bucket. The platform limits [one upload](worker.md#attachments), to 100 MB on its smaller plans |
| Erase documents | Yes | No, the start is refused with `privacy` | Yes, with one object, but the platform can bring back the last 30 days of the whole store, and nobody can remove one document from that. The answer names the day in `recoverableUntil`. With several objects, the start is refused |
| Backup | `ph-rs backup`, of a stopped or a running server | `ph-rs backup --url`, or the tools of PostgreSQL | `ph-rs backup --url`, one for each object. The platform also keeps each moment of the last 30 days |
| Update | Stop the old one, start the new one | One copy after the other, except after [some changes of the store](operations.md#several-servers-with-one-store) | `ph-rs cloud deploy`. Some requests can fail for a moment |
| Nobody uses it | It runs on | Copies that only answer requests can stop. One for the background work runs on | The object sleeps after about 10 seconds. An open Connect with a synchronized drive [keeps it awake](worker.md#typescript-clients) |
| You pay for | The machine and its disk | The copies, PostgreSQL and the bucket | [Use](#what-you-pay-for), and the plan of the platform |

## The first deployment

You need Node 24 and [`ph-rs`](install.md). The project that you make has settings and no code of the server.

**The npm package with the server is not published yet.** Build it once in a checkout of this repository, with the tools of [Start it](worker.md#start-it):

```sh
npm ci --ignore-scripts
npm run build:worker
npm run pack:worker        # prints the path of the .tgz file
```

1. **Make the project.** Put your own address and account in place of these. `ph-rs login` prints your account. Without a domain in your Cloudflare account, use `https://notes.TEAM.workers.dev`, with the name of your account for `TEAM`. The command makes the folder `notes`. Run it in the checkout, where the path of the package is right, and move the folder out of it before you put it into Git. The [Worker guide](worker.md#make-the-project) describes the options and the files.

   ```sh
   ph-rs cloud init notes --server target/worker/powerhousedao-ph-worker-0.1.0.tgz \
     --url https://notes.example.org \
     --admin 0x1111111111111111111111111111111111111111
   ```

2. **Try it on your computer.** This needs no account. Open `http://127.0.0.1:4001/explorer`, and stop the server with Ctrl+C.

   ```sh
   ph-rs cloud dev notes
   ```

3. **Look at the plan.** This needs no account either, and it sends nothing.

   ```sh
   ph-rs cloud deploy notes --dry-run
   ```

4. **Deploy it.** You need an account with the plan Workers Paid. Run `npx wrangler login` in the folder `notes` first. The command shows what it creates, and asks before it does so.

   ```sh
   ph-rs cloud deploy notes
   ```

5. **Save two files.** `.prod.vars` has the signing key. Keep a copy at a safe place and never in Git, because the platform does not show it again. `deployments.json` has no secret. Put it into Git, because `ph-rs cloud rollback` needs it.

6. **Open `/ready` of your address.** It answers with status 200, and its text names what is missing. If it does not answer, read [the errors](#errors-and-their-repair).

CI runs the steps 1 to 3 with the commands of this page, in [a test](../crates/ph-worker/tests/cloud.mjs).

## The daily work

| Task | What to do |
| --- | --- |
| Use your own domain | Write it into `PH_SWITCHBOARD_PUBLIC_URL` in `wrangler.jsonc`, and deploy. [The command makes the DNS record](worker.md#deploy-it-to-your-account) |
| Serve Connect at the same address | Add [the ZIP of a site](worker.md#the-connect-site) to the project |
| Add a secret | Write it into `.prod.vars`, and deploy. [The list of all names](worker.md#settings-and-secrets) |
| Replace a secret | `npx wrangler secret put NAME`, and write the new value into `.prod.vars` too. For the two keys of the server, follow [Change the keys](worker.md#change-the-keys) |
| Change a setting | Edit `PH_CONFIG` in `wrangler.jsonc`, and deploy. [The reference](settings.md) says which settings work in a Worker |
| Install a package | [`ph-rs install NAME --url … --server-token-env …`](worker.md#install-a-package), with the variable that has the token of an administrator. This needs no deployment |
| Update the server | Install the newer npm package in the project, and deploy. For a `.tgz` file, copy it over the one in the project, run `npm install ./<name of the file>` there, and deploy. `ph-rs cloud init` keeps the old file. [The command says what changes in the store](worker.md#update-it-and-go-back) |
| Go back to the version before | [`ph-rs cloud rollback`](worker.md#update-it-and-go-back). **It can cost the newest edits**, and the command says so before |
| Make a backup | [`ph-rs backup --url …`](worker.md#back-up-and-move-a-store), one for each object. Save the two keys apart. [The files](worker.md#the-attachments-of-a-moved-store) and [the tables of packages](operations.md#back-up-the-tables-of-packages) are not in it |
| Restore a backup | [`ph-rs restore --url …`](worker.md#restore-into-a-worker), into a new and empty server |
| Move a native server into a Worker, or back | [`ph-rs cloud move`](operations.md#move-a-server-to-a-worker-or-back) |
| Run the same project without the platform | [`ph-rs cloud serve`](worker.md#run-it-on-a-private-server), an experiment. The [native server](deployment.md) is the better choice for a private computer |
| Get more space or speed | Add [objects](worker.md#several-objects), and [move a drive](worker.md#move-a-drive) from one to another. The number of objects can only grow, and `ph-rs cloud move` and going back to an earlier store do not work with several |
| Watch the server | [The log and the metrics](worker.md#logs-metrics-traces-and-error-reports), and `/ready` |

**The limits** are in the Worker guide: for [requests and memory](worker.md#limits), [the size of the database](worker.md#a-database-that-is-nearly-full), [models](worker.md#limits-of-a-model) and [code of packages](worker.md#limits-of-package-code). [What does not work yet](worker.md#what-does-not-work-yet) is there, too.

## What you pay for

This page has no prices, because they change. Read them at the provider: [Workers](https://developers.cloudflare.com/workers/platform/pricing/), [Durable Objects](https://developers.cloudflare.com/durable-objects/platform/pricing/), [R2](https://developers.cloudflare.com/r2/pricing/), [Containers](https://developers.cloudflare.com/containers/platform/pricing/). The size of the bill depends on this:

| Part | What makes it larger |
| --- | --- |
| The plan | A server needs Workers Paid, also if nobody uses it |
| Requests | Each request and each alarm. Messages over a WebSocket count too, but less |
| The time that an object is awake | Everything that wakes it often, or does not let it rest for 10 seconds: [an open Connect with a synchronized drive](worker.md#typescript-clients), a peer with [a small `idleMs`](worker.md#other-switchboards), a trigger that [polls each minute](worker.md#pieces-of-workflows), a scraper of the metrics, a [subscription of a package](worker.md#subscriptions-while-the-object-sleeps). With several objects, each one counts |
| Rows of the database | Each edit writes [about 16 rows](worker.md#size-and-speed), and processors and indexes add more |
| The size of the database and of the bucket | The history, which only grows, and the attachments |
| The container | Its time, if you have [a companion](worker.md#code-that-needs-node). It ends five minutes after the last connection |
| PostgreSQL | Another provider, only for the tables of packages |

`powerhouse_database_rows_written_total` and `powerhouse_starts_total` in [the metrics](worker.md#logs-metrics-traces-and-error-reports) show the use of your own server. For the other platforms, see [what your account pays for](deployment.md#deploy-to-vercel-cloud-run-or-flyio).

## Errors and their repair

For most errors, the answer says what is wrong. If the server does not start or ends, the reason is in the log. `npx wrangler tail` in the project shows new lines, and the dashboard of the platform has the earlier ones.

| What you see | Cause | What to do |
| --- | --- | --- |
| `ph-rs cloud deploy` stops before it asks | A setting is wrong, a secret or an administrator is missing, nobody is signed in at the platform, or a newer version of the server runs there | The message names it. Correct it, and run the command again |
| `SERVER_NOT_STARTED`, or a page that names bindings | The deployment has no key, no address or no administrator, or a setting is refused | Add what the page or [the answer](worker.md#if-something-is-missing) names. Every other reason is only in the log |
| `HOST_NOT_ALLOWED` | The request has another address than the settings | Correct [the address](worker.md#the-address-and-the-administrators), or add the name to `server.allowedHosts` |
| `SERVER_UPDATES` | Two versions of the server run for a moment after a deployment | Wait some minutes. Do not leave out several versions in an update |
| `SERVER_RETURNS` | A `rollback` takes the store back | Wait for the end of the command. If it stopped, run it again |
| `SERVER_CANNOT_RETURN` | The store moved away, the server has several objects, or the platform does not have the moment | [Deploy the newer version again](worker.md#update-it-and-go-back) |
| `RESTORE_NOT_COMPLETE` | The server waits for the rest of an archive | Run [the same `restore`](worker.md#restore-into-a-worker) or `move` again |
| `STORE_MOVED` | The store is in another server | Use the address in `movedTo`. See [the move](operations.md#while-the-old-server-is-closed) |
| `SERVER_RESTARTED` | The object ended before it answered, for example during an update or after an error | Read the document before you repeat an edit. If it comes again and again, look for [work that ends the server](worker.md#work-that-ends-the-server) |
| `WRITE_UNCONFIRMED` | The database went away during a write, and the write can be done already | Look for the job in `jobId` and for the new documents in `documentIds` before you send it again. See [an outage of the database](operations.md#an-outage-of-the-database) |
| `SERVER_BUSY` or `TOO_MANY_STREAMS` | Too much runs at this moment | Repeat it after some seconds, and send less at once |
| `PAYLOAD_TOO_LARGE` or `ANSWER_TOO_LARGE` | One request or one answer is above [a limit](worker.md#memory) | Send or ask for less. Put large data into [an attachment](worker.md#attachments) |
| `WriteRefusedError` for a large document | Its state is above the limit | Make it smaller, or [raise the limit](worker.md#memory) with care |
| `StoreFullError` | The database has 9.5 GB | [Make room](worker.md#a-database-that-is-nearly-full) |
| `EXECUTOR_CRASHED` | This job ended the whole server several times | [Find the job](worker.md#work-that-ends-the-server), and correct the model |
| `DRIVE_NEEDED`, `DRIVES_APART`, `WRONG_OBJECT`, `TOO_MANY_NAMES`, `DRIVE_MOVING`, `OBJECT_UNAVAILABLE` | The server has several objects | [Read what each code means](worker.md#what-a-client-has-to-do) |
| `/ready` names a package | Its code did not start, or it needs Node or a database | [Read what is missing](worker.md#start-of-a-package). The server tries it again by itself |
| The error 1042 in the log, for a peer | The Worker cannot reach another one in the same zone | Add [the compatibility flag](worker.md#other-switchboards) |
| Edits of a peer arrive late | A quiet peer waits longer each time, up to a minute | Set a smaller [`idleMs`](worker.md#other-switchboards) |

[Find the cause of a problem](troubleshooting.md) has the messages that each server can give.
