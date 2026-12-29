# Run a Switchboard in a Durable Object

[ph-worker](../crates/ph-worker) is a Switchboard for Cloudflare Workers. One Durable Object is one server, and [several can be one too](#several-objects): the program runs as WebAssembly in the object, and its documents are in the SQLite database of the object. **Begin with [Choose where a server runs](serverless.md).** That page compares the Worker with the other servers, leads you through the first deployment, and lists the daily tasks and the errors. This guide has the details of each part.

**It is not ready for production yet**, and it has [never run on a real account](serverless.md#what-nobody-has-tried-yet). [Some work does not run yet](#what-does-not-work-yet), and the settings and the data can still change without a way to move them.

## Start it

This runs the server from a checkout, in `workerd`, the open source runtime of Cloudflare Workers. It needs no account and no project. Install the tools of the [qualification guide](qualification.md#reproduce-the-checks). `wasm-bindgen` must have the version in `Cargo.lock`. The build also compiles C, so it needs a `clang` that can write WebAssembly. The one of Linux distributions and of Homebrew (`brew install llvm`) can, and the one of Xcode cannot. The build looks for it, and `CC_wasm32_unknown_unknown` names another one. Then run this from the root of the repository:

```sh
npm ci --ignore-scripts
npm run build:worker
node crates/ph-worker/js/local.mjs --config examples/switchboard.worker.json
```

Open `http://127.0.0.1:4001/explorer`. The server listens only on this computer. **With the settings of the example, everybody who reaches it can read and write.**

| Option | Meaning |
| --- | --- |
| `--config FILE` | The [settings](settings.md) of a server as JSON |
| `--data DIR` | The folder for the database, the attachments and the key. The default is `.powerhouse-worker` |
| `--port NUMBER` | The default is 4001. Then also change the port of `server.publicUrl` in the settings |
| `--secret NAME` | Gives this environment variable to the server as a secret. Repeat it for more |
| `--examples` | Runs the build with the example models. First make it with `npm run build:worker -- --examples`, and set `node.examples` to `true` |

The program has the system models, for example the drive, but not the example models.

The first start creates a signing key in `key.json` in the folder of the data. It takes the key from `PH_RENOWN_PRIVATE_KEY` instead if you set this variable. Keep the key together with the data: with another key, the server is another signer.

## Deploy it

`ph-rs cloud` makes a small project for a deployment, runs it on your computer, and deploys it to your Cloudflare account. The project has settings and no code of the server, which comes from an npm package. So it needs Node 24 and [`ph-rs`](install.md), but no Rust. [The first deployment](serverless.md#the-first-deployment) has the commands in their order. This part describes what each of them does.

**The npm package is not published yet**, and so there is no public template and no button either. Until then, you build the package yourself and name the file with `--server`.

**No command was tested on a real account.** The tests use the real `wrangler`, the tool of Cloudflare, only without an account, and a false one that records its calls.

### Make the project

`ph-rs cloud init` asks for two things, or takes them as options:

| Option | Meaning |
| --- | --- |
| `--url` | The address for the clients. `https://docs.example.org` is a domain of your Cloudflare account. `https://notes.TEAM.workers.dev` is free, and `TEAM` is the name of your account there |
| `--admin` | The account of the first administrator, `0x` with 40 digits. [`ph-rs login`](commands.md#commands-of-typescript) prints the one of your sign-in. Repeat it for more |
| `--name` | The name of the Worker. The default is the name of the folder |
| `--server` | The packed file. The command copies it into the project |

It writes `wrangler.jsonc` with all bindings, limits and settings, and a `README.md`. **A second run writes only what is missing**, so you can change each file. The file `.dev.vars` gets a new signing key for your computer. Only your account can read it, and `.gitignore` names it.

### Run it on your computer

`ph-rs cloud dev` needs no account. The first run installs `wrangler` with `npm ci`, which takes 230 MB. The server answers only this computer, at `http://127.0.0.1:4001` or the port of `--port`. Its data is in `.wrangler/` of the project. The settings are the ones of the deployment, only the address is another one.

### Deploy it to your account

**A server needs the plan Workers Paid**, because the free one permits neither a program of this size nor its time for one request. It costs money each month, and your account also pays for what the server uses.

Sign in with `npx wrangler login` in the project, or set `CLOUDFLARE_API_TOKEN`. Then `ph-rs cloud deploy` does this:

1. It checks the settings with the code of the server. A wrong setting, a missing administrator or a configuration that would delete the class of the object stops it before the first request.
2. It asks your account what is there, and shows what it will create: the Worker with a new database, the R2 bucket, and each secret that the settings need. **It asks before it creates anything.** `--yes` agrees, for a script.
3. It makes the signing key if there is none, and writes a copy into `.prod.vars` before it stores the secret. **Keep this copy at a safe place.** Cloudflare never shows a secret again, and with another key the server is another signer.
4. It calls `wrangler deploy`, waits until `/ready` answers, and prints the address. `--wait SECONDS` changes the limit of 300 seconds.

- **You can stop it at any moment and run it again.** It creates only what is missing. It never deletes a class, a bucket or a secret, and never replaces a secret that is there. To change one, use `npx wrangler secret put NAME`.
- `--dry-run` prints the whole plan as JSON, and needs no account. It builds the Worker with `wrangler deploy --dry-run` and sends nothing.
- For other secrets, for example the one of `server.metricsTokenEnv`, write a line `NAME='…'` into `.prod.vars` or set the variable. The file wins, and the plan names the source. The command says which one is missing. It gives secrets to `wrangler` through a pipe, and never as an argument.
- **A domain needs no other step.** The command gives the domain of the address to `wrangler`, which makes the DNS record and the certificate. The domain must be in the same account. If it already leads to something else, `wrangler` asks. Without a terminal it does not ask and replaces the record, and so `ph-rs` names this in the plan and needs `--yes`. If `wrangler.jsonc` has `routes` of its own, the command uses these.
- **The name must be free in your account**, because a deployment replaces the code of a Worker with the same name. If one is there without a signing key, the plan says so before you agree. Environments of `wrangler` have no effect, because each would be another, empty server.
- **[An update](#update-it-and-go-back)** is a newer package in `package.json`, `npm install`, and another `ph-rs cloud deploy`. If the version differs from the one of `ph-rs`, the command warns, because it checks the settings with its own code.
- The next step is often [a package](#install-a-package).

### Update it and go back

A new version of the server can change the form of its store. `ph-rs cloud deploy` tells this before it asks you, and `--dry-run` has it as `storedForm`:

| Change | What happens |
| --- | --- |
| Quick | It touches a fixed number of rows. The server does it when it starts |
| Slow | The server works, and converts the records beside its requests. It goes on after a restart. [`ph-rs maintenance status`](operations.md#maintain-a-running-server) shows how far it is |

The command also says whether the version before can still read the store afterwards. It notes each deployment in `deployments.json` in the project, with a moment before it began, by the clock of the platform. **Put this file into Git.** It has no secret, and nobody can go back without it. If an upload ends without an answer, the next `deploy` or `rollback` asks the platform what runs.

The changes are the ones of the server package in the project, whose version can differ from the one of `ph-rs`. The package has them as `store` in its `package.json`.

```sh
ph-rs cloud rollback notes --dry-run    # says what would happen
ph-rs cloud rollback notes
```

`rollback` deploys the version before the present one again, with the settings that it had. `--to VERSION` takes an earlier one from `deployments.json`. What happens to the store depends on the change:

- **The version before can read the store.** Then the store stays as it is, and nobody loses an edit.
- **It cannot read the store.** [Several objects](#several-objects) cannot go back to one moment, so the command stops before it changes anything. With one object, the whole store goes back to the moment before the upload, with the [point-in-time recovery](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/#pitr-point-in-time-recovery-api) of the platform. **Everything that people changed since then is lost.** The command names the moment and asks. `--yes` does not agree to that, only `--lose-newer-edits` does. The platform keeps 30 days. The server is closed until the earlier version is ready.

**A rollback never takes away an object.** `deployments.json` also has the number of [objects](#several-objects) of each deployment. If the earlier version has fewer than a later one, it would not start, because drives can be in all of them. The command then stops before it changes anything. Install the earlier server in the project instead, leave `PH_SWITCHBOARD_OBJECTS` as it is, and run `ph-rs cloud deploy`. For a deployment of an earlier `ph-rs`, which did not note the number, there is only a warning.

For the second case, the command first deploys the present version with the variable `PH_RETURN_TO`. The object then starts no server. It tells the platform the moment, and answers every request with status 503 and the code `SERVER_RETURNS`. Only then the command deploys the earlier version. If it stops in between, run it again. As soon as the earlier version runs, a second run does not take the store back again. A server whose store [moved away](operations.md#move-a-server-to-a-worker-or-back) does not go back: another server has the store now, and both would take changes. Then run `ph-rs cloud deploy`, which opens it as it was. The log has the bookmark of the store before the return, for a person who has to undo it.

- **The tables of packages do not go back.** They are then ahead of the store. [Clear and replay](#tables-of-packages) each processor with tables.
- **The files in the bucket do not go back.** An attachment from after the moment stays there, and no document names it. What the server removed since then is still there too, because it keeps such files for 35 days.
- **An earlier version never opens a store that it cannot read.** It changes nothing, and its log names the version that you need.
- During a deployment, the Worker in front and the object can have different versions for some minutes. Each works with its own version and the one before. With a larger distance, requests get status 503 and the code `SERVER_UPDATES`. So do not leave out several versions, or expect a short pause.

**What was not tried:** the recovery exists only on the platform, and not in `workerd` on a computer. The tests check the order of all calls against a false platform. The same is true for the answer of `wrangler deployments status`.

### If something is missing

A deployment without a key, an address or an administrator does not start a server. **It never makes a key by itself**, because nobody would have a copy. A browser gets a page that names what is missing, and can make a key that stays in the browser. Every other request gets the status 503.

### A template with a button

[examples/cloud](../examples/cloud) is what `ph-rs cloud init` writes for a person who answered nothing, and a test compares both. It is ready for a public repository and a [Deploy to Cloudflare button](https://developers.cloudflare.com/workers/platform/deploy-buttons/). By its documentation, the button makes the Durable Object and the bucket, and asks for the address, the administrator and the signing key. **What only an account can show:** if the form accepts an empty key, and if it needs help with `PH_CONFIG` or the Worker Loader. The page above covers what the form leaves out.

A maintainer publishes it in these steps:

1. Publish the package, with the steps in [pack.mjs](../crates/ph-worker/js/pack.mjs). The name is only in [its manifest](../crates/ph-worker/npm/package.json).
2. Copy `examples/cloud` into a public repository, and try the button from there on a real account.
3. Add the button to the `README.md` of that repository:

   ```md
   [![Deploy to Cloudflare](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=ADDRESS_OF_THE_REPOSITORY)
   ```

## Run it on a private server

`ph-rs cloud serve` runs the project of a deployment on your own computer, in [`workerd`](https://github.com/cloudflare/workerd), without an account and without the platform.

**This is an experiment. For a private computer, the [native server](deployment.md) is the better choice today.** `workerd` lists Durable Objects as supported, but [its configuration](https://github.com/cloudflare/workerd/blob/main/src/workerd/server/workerd.capnp) marks their storage on a local disk as experimental: a newer version may not read the files of an older one. The bucket, the static files and the loader for package code are [experimental](https://github.com/cloudflare/workerd#supported-services) as a whole. So make [backups](#back-up-and-move-a-store) with `ph-rs backup`, and not only copies of the folder. You can [move to a native server](operations.md#move-a-server-to-a-worker-or-back) at any time.

```sh
ph-rs cloud init --server ph-worker.tgz --url https://docs.example.org --admin 0x… notes
npm ci --prefix notes
ph-rs cloud serve notes --data-dir ./notes-data
```

The server answers at `http://127.0.0.1:4001`, only on this computer. The command prints one line of JSON when `/ready` answers with 200, and then runs until you stop it.

| Option | Meaning |
| --- | --- |
| `--data-dir DIR` | The folder for everything that the server stores. It must be new, or the one of an earlier start |
| `--port NUMBER` | The default is 4001 |
| `--public-url URL` | The address for the clients, in place of `PH_SWITCHBOARD_PUBLIC_URL` in `wrangler.jsonc` |
| `--workerd FILE` | The program, in place of the one in `node_modules` of the project |
| `--client-address-header NAME` | The header in which your proxy writes the address of a client |
| `--allow-private-network` | The server can reach private addresses and this computer, for example a database or another server. The [gateway](#the-network-of-a-package) still refuses private addresses in the URL of a package, but a package can reach them through a public name. Use the option only with packages that you trust |
| `--companion HOST:PORT` | A running `ph-extension-host` for [code that needs Node](#code-that-needs-node) |

- **The command downloads nothing.** `npm ci` installs `workerd` together with `wrangler`. The command needs version 2026-12-17 or later, and one that is not older than the `compatibility_date` in `wrangler.jsonc`. It says so before it writes a file.
- **Other computers need a proxy with TLS**, as for a [native server](deployment.md#serve-https). It must run on the same computer and keep the `Host` header. Name the header that it writes with `--client-address-header`, such as `X-Forwarded-For`. The last address in it counts. Cloudflare Tunnel writes `CF-Connecting-IP`. Without this option, all clients share the limits for one address.
- An `OPEN` server with a public address does not start. `PH_ALLOW_PUBLIC_OPEN=true` or `server.allowPublicOpen` accepts it.
- If the server cannot start, the command ends, and the log has the reason.
- The secrets come from `.prod.vars` of the project or from the environment, as for [a deployment](#settings-and-secrets). `workerd` gets them in its environment and not in a file. The first start creates the signing key in `.prod.vars`. **Keep a copy of this file.** The command refuses a folder with documents without the key.
- When `workerd` ends by itself, it starts again after a second. The pause doubles up to a minute if this repeats. Ctrl+C and `SIGTERM` let the running requests finish first, for at most 5 seconds. An open WebSocket, as each Connect has one, uses this time up. On Windows, `workerd` ends at once. An edit that got its answer is stored in each case.
- One folder has one server. A second start with the same folder is refused.
- To update, install the newer npm package in the project, and start the command again.
- The log goes to stderr.

The folder has these parts:

| Part | Contents |
| --- | --- |
| `objects/` | The database of the object |
| `files/` | The bucket: attachments, packages and [old operations](#old-operations) |
| `server/` | The program, the static files and the configuration. Each start writes them again |
| `serve.lock` | Shows that a server uses the folder |
| `workerd.version` | The version that used the folder last. The command refuses an older one, because it could misread the files |

To copy the folder, stop the server first, and copy all of it. If a newer `workerd` does not start, use one that is newer still, or go back to a copy from before.

What is different from the platform:

- **There are no earlier moments of the database.** `ph-rs cloud rollback` does not work here, and only your backups help after a mistake. After an erasure, the answer still names the 30 days of the platform, although nothing can bring the document back from this folder. Your copies of the folder can still have it.
- **A power failure can cost an attachment that somebody uploaded just before**, because the bucket of `workerd` does not wait for the disk. The end of a process costs nothing.
- `workerd` has no [Hyperdrive](#tables-of-packages). Write the binding for the tables of packages into `.prod.vars`, with the URL of the database as its value. A database on this computer or in a private network needs `--allow-private-network`.
- There are no containers. For the companion, start `ph-extension-host` with a token in `PH_EXTENSION_HOST_TOKEN` and an address in `PH_EXTENSION_HOST_LISTEN`. Give the same token to the server as `PH_COMPANION_TOKEN`.
- Code of your own, in `src/worker.js` or another `main`, does not run, because `wrangler` would have to bundle it. The command refuses such a project.
- The limits of the platform for the time and the memory of a request are not here.
- [`workerd` is not a hardened sandbox](https://github.com/cloudflare/workerd#security). Install only packages that you trust, or run the server in a virtual machine.

## Settings and secrets

The Worker reads these bindings:

| Binding | Kind | Meaning |
| --- | --- | --- |
| `SWITCHBOARD` | Durable Object namespace | The class `Switchboard`, with SQLite |
| `ASSETS` | Static files | The scripts of the explorer and of the page for administrators, the files of [the Connect site](#the-connect-site), and the folder `public`. Without it, these pages have no scripts |
| `LOADER` | Worker Loader | Optional. Loads [the code of packages](#code-of-packages). Without it, a package has only its models |
| `COMPANION` | Durable Object namespace or service | Optional. Leads to [the companion](#code-that-needs-node), which runs code that needs Node. A namespace has the class `Companion`, with SQLite and a container. Only with `extensions.companion` |
| `PH_COMPANION_TOKEN` | Secret | Required if `COMPANION` is a service. The token of this start of the companion |
| The name in `extensionDatabase` or `extensionDatabases` | Hyperdrive, or a secret | Optional. The PostgreSQL database for [the tables of packages](#tables-of-packages) |
| `PH_CONFIG` | JSON | The settings, with the names of a [settings file](settings.md) |
| `PH_SWITCHBOARD_PUBLIC_URL` | Text | The address for the clients. It wins over `server.publicUrl` |
| `ADMINS` | Text | The administrators, with commas. It wins over `authorization.admins` |
| `PH_RENOWN_PRIVATE_KEY` | Secret | Required. The signing key, as [for a server with its identity in the store](operations.md#keep-the-identity-in-the-store) |
| `PH_RENOWN_NEXT_PRIVATE_KEY` | Secret | Optional. Another signing key, to [change it](#change-the-keys) |
| `PH_WORKFLOWS_SECRETS_MASTER_KEY` | Secret | Required if the server runs [workflows](#workflows). The key of their vault |
| `PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY` | Secret | Optional. Another key of the vault, to [change it](#change-the-keys) |
| `PH_ACCOUNT_CREDENTIAL` | Secret | Optional. The signed credential of the account of the server, as JSON |
| `PH_ATTACHMENTS` | R2 bucket | Optional. The bucket for the [attachments](#attachments) and the [packages](#install-a-package). Without it, the server has no attachment routes and takes no packages, and its log has a warning |
| `SENTRY_DSN` | Secret | Optional. Turns on [error reports](#logs-metrics-traces-and-error-reports). The other [variables of the telemetry](operations.md#metrics-traces-and-error-reports) can be text bindings |
| `PH_SWITCHBOARD_NAME` | Text | Optional. The name of the object. The default is `switchboard`. **Another name is another, empty server** |
| `PH_SWITCHBOARD_OBJECTS` | Number | Optional. [How many objects](#several-objects) are this server, from 1 to 32. The default is 1. **You can only increase it** |

Every other secret has the name of the [environment variable](settings.md#environment-variables) that the settings ask for. A secret in `PH_CONFIG` would be readable for everybody who can see the deployment.

- **Without workflows, `PH_RENOWN_PRIVATE_KEY` is the only secret that a start needs.** Without a credential, the server signs as a device and not for an account. The accepted credentials and the owner are always in the database of the object, so `node.identityStore` has no effect. No command can write an account into this database, so `PH_ACCOUNT_CREDENTIAL` is the way to give the server one.
- **You can start with the settings file of a native server.** The platform has no folder, no port and no process, so some settings cannot work. The column "In a Worker" of the [reference](settings.md#settings-file) shows them:
  - *No meaning*: the server starts without this setting, and its log has one warning for it.
  - *Refused*: without this setting, the server would do something else than you asked for. It does not start, and the log names all such settings with the reason.
  - A setting with its default value counts as absent.
- The server counts as one with a public address. So it refuses the policy `OPEN` without `server.allowPublicOpen`, and it gives no rights to callers from the same computer.

If a setting or a secret is wrong, each request gets the status 503 with the code `SERVER_NOT_STARTED`. The answer names the key, the address and the administrators [if one of them is missing](#if-something-is-missing). Every other reason is only in the log, which never has a secret.

### The address and the administrators

- **`server.publicUrl` is required**, for example `"https://docs.example.org"`, here or in the binding `PH_SWITCHBOARD_PUBLIC_URL`. The server writes it into links, and a request with another `Host` gets status 403 with the code `HOST_NOT_ALLOWED`. `/health` and `/ready` answer under each name. `server.allowedHosts` adds more names. An IP address and a name without a dot [always pass](operations.md#addresses-browsers-and-proxies), as on a native server.
- **Without a policy, the server uses `DOCUMENT_PERMISSIONS`**, and not `OPEN` as a native server does.
- For sign-in, set `node.renown` to a [Renown service](operations.md#sign-in-with-a-renown-service).
- **The server does not start if nobody can be an administrator.** An empty binding `ADMINS` counts as a forgotten one. Without this binding, one of these is enough:
  - an account in `ADMINS` or `authorization.admins`. The policy `ADMIN_ONLY` always needs this
  - with `DOCUMENT_PERMISSIONS`, a Renown service. Everybody who signs in can create documents, and administers these
  - with `DOCUMENT_PERMISSIONS`, an owner or administrator of a document that is already in the database. The server looks at about 1,000 documents. If none of them has one and there are more, it starts with a warning in its log
  - the policy `OPEN` with `server.allowPublicOpen`, where everybody can do everything, and [store files at your cost](#attachments)
- `authorization.ownerClaim` is refused. On the internet, the first stranger who signs in would own the server.

### The Connect site

A Worker serves [a Connect site](connect.md) with the settings of a native server. Copy the ZIP into the project, and name it in `wrangler.jsonc`. The path starts at the folder of the project:

```jsonc
"PH_CONFIG": {
  "server": {
    "connect": { "bundle": "site.zip", "sha256": "EXPECTED" }
  }
}
```

`settings` and `contentSecurityPolicy` work as [on a native server](connect.md#limit-what-the-pages-can-load), and the pages have the same policy.

**The files are not in the program.** `ph-rs cloud dev` and `ph-rs cloud deploy` check the ZIP and write its files into `.wrangler/site`. They refuse a site with other models or replay settings than the server has, and a site that needs a drive which `node.drives` does not name. This happens before the first request to your account. If you call `wrangler` yourself, first run this command after each change of the ZIP or of `server.connect`:

```sh
ph-rs cloud site notes
```

`wrangler` then runs `assets.mjs` of the npm package. It puts the files of the server, of the site and of `public/` into `.wrangler/assets`. `ph-rs cloud init` writes the entries `build` and `assets` for this. If the ZIP changed since the last `ph-rs cloud site`, `assets.mjs` stops. An older project needs both entries too, and `ph-rs cloud deploy` prints them if they are missing.

[`local.mjs`](#start-it) runs the same command, so it needs `cargo build --locked -p ph-cli` once. There the path of the ZIP starts at the folder of the settings file.

| Request | Who answers |
| --- | --- |
| A file of the site, of the explorer or of `public/` | The platform. No code runs |
| A page of the site, and its configuration | The Worker in front. The object does not start |
| The configuration of a site with `${drive:SLUG}` | The object tells the ids of its drives once. Then each Worker in front keeps them |
| Everything else, also `/explorer` and `/admin` | The object |

- **The names of the API stay with the API.** A site cannot have a file with such a name, and a path below `/graphql`, `/api` or another one of them never gives the page of the site. Only a file of `public/` can hide a route.
- Everybody can read the files and the configuration, as on a native server. Never put a secret into them.
- **The object starts only with the files of its own settings.** After a deployment with older files, the server does not start, and its log says so. An installed package must also fit to the models of the site.
- **A file of `public/` also wins over one of the site**, and the build prints a warning. `ph-rs cloud init` writes a `robots.txt` that keeps search engines away. Remove it if the site has its own one.
- A site cannot have the files `admin.css`, `admin.js`, `_headers`, `_redirects`, `_routes.json` and `_worker.js` at the root, because the server or the platform uses these names. A file can have at most 25 MB.
- The platform sends a client from a name with `@` or `+` to its encoded form, for example from `/@team/a.js` to `/%40team/a.js`. A native server answers at once.
- **Every address of the Worker serves the files, the pages and the configuration.** The API answers only at the address of the settings, so open Connect there. The static files have no line in the log and no headers for `server.origins`. The lines of the Worker in front have the route `(static)`.

### Change the keys

Do this if somebody else could have read a key. The guide [Replace a leaked key](operations.md#replace-a-leaked-key) tells what a thief can do and what to do on other servers. Its commands also work with `--url`, while the server runs. A program cannot change the secrets of the platform, so you add the new key first and remove the old one at the end. Each `wrangler secret put` starts the server again. **Keep a copy of both keys until the last step is done**, because the platform does not show a secret again. Do not restore a backup in between. The commands need `server.inspectionAdmin` and the token of an administrator.

**The signing key:**

1. Make a new key as in [the guide](operations.md#2-replace-the-keys), and store it: `npx wrangler secret put PH_RENOWN_NEXT_PRIVATE_KEY`. The server still signs with the first key. Until step 2, you can delete the secret again.
2. Run the command. It gives the new key full access to each protected document that the server can manage, and prints both keys. From now on the server needs the new key to start:

   ```sh
   ph-rs identity rotate --url https://docs.example.org --token-env TEAM_TOKEN
   ```

3. Start the server again, for example with `npx wrangler deploy`. From this start on the new key signs, and the server accepts the old one no longer. The log has a line about that.
4. If the server has `PH_ACCOUNT_CREDENTIAL`, replace it with a credential for the new key. Until then the server signs as a device, and the log has a warning.
5. Run the command again. It gives the access to the account from step 4, and also finds the documents that the server protected between steps 2 and 3. If it warns about documents that refused the new key, such as those of a package that you removed, only the old key can change them.
6. Store the new key as `PH_RENOWN_PRIVATE_KEY` too. Then delete `PH_RENOWN_NEXT_PRIVATE_KEY`.

The operations that the old key signed stay valid. If the new key is in neither secret after step 2, the server does not start, and the log names the key that it needs.

**The key of the vault:**

1. Store the new key: `npx wrangler secret put PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY`.
2. Run `ph-rs workflow secrets rotate --url …`. It encrypts everything in the vault again, and workflows go on meanwhile. The command takes about 30 seconds, because a step that began before can still store a value.
3. When the command has ended without an error, store the new key as `PH_WORKFLOWS_SECRETS_MASTER_KEY`, and then delete the other secret. If somebody cancelled it, run it again first.

### Limits

These are the limits of requests and [answers](#memory). [Uploads](#install-a-package), [models](#limits-of-a-model) and [code](#limits-of-package-code) of packages have others. An object has 128 MB of memory for the program, its documents and the requests. So two [limits of a server](operations.md#request-limits) matter more here:

- **`server.limits.maxBodyBytes` is 4 MiB if you do not set it**, and not 50 MiB. A request needs several times the size of its body. The limit does not count for [the pushes of a sync client](#large-pushes), for files and for [the archive of a package](#install-a-package). A higher limit helps only up to [what fits into the memory](#memory).
- `server.limits.maxMessageBytes`, for one message over a WebSocket, is 4 MiB too if you do not set it. A longer message closes the socket with 1009. If all messages that wait have more together, for example during the sign-in, it closes with 1013.
- `server.limits.maxConnections` counts only event streams and WebSockets here, because the platform owns the connections. Seven eighths of the number can be open. The next one gets status 503 with the code `TOO_MANY_STREAMS`.
- [The subscriptions](#subscriptions-while-the-object-sleeps) of one WebSocket can have 1 MiB together, with their variables. The next one gets the error `PAYLOAD_TOO_LARGE`. An event stream can have 512 KiB, and a larger one gets status 413.
- **The server keeps the permissions and the parents of 4,096 documents in memory**, each grant and each parent counted as one more. Without a limit, a database with many documents would not fit. The server reads the others from its own database at the moment when a request needs them, so nobody gets a wrong answer. A list for somebody who can read few of many documents then takes more time.

#### Memory

The platform ends an object that needs more memory than it has. The clients then get no answer, or [an error that does not say what happened](#how-it-works). So a Worker refuses a request that is too large before it runs, and an answer before it is written:

| What | Limit | Answer |
| --- | --- | --- |
| One request, such as an edit with its variables or one operation of a push | 5 MiB as a weight, below the 4 MiB of its body | 413 with `PAYLOAD_TOO_LARGE`. A WebSocket closes with 1009 |
| All requests that run at the same time | 5 MiB as a weight, together | 503 with `SERVER_BUSY` and `Retry-After`. A WebSocket closes with 1013 |
| One answer | 20 MiB as a weight. Each field that runs counts 320 bytes until its object is complete | 200 with the error `ANSWER_TOO_LARGE` at the fields that have no place, 100 times at most. A route without GraphQL has status 500 |
| All answers that the object prepares or sends | A quarter of their weight, in the 5 MiB of the requests | 503 with `SERVER_BUSY` and `Retry-After`. A subscription ends after an event with one of the two errors |
| One page of documents, operations or a sync client | 4 MiB as a weight | None. The page ends early, and its cursor names the next one |
| The check of a document in the [inspector](operations.md#who-can-use-the-inspector) | 8 MiB as a weight for its history, and one check at a time | `HISTORY_TOO_LARGE` |
| The actions of one job | 4 MiB as JSON, and 2,048 actions | The error of the edit names the setting |
| The state of one document | 4 MiB as a weight | `WriteRefusedError` |
| The state of a document and an edit of it | 6 MiB as a weight, together | `WriteRefusedError` |

**The weight of JSON is its size in bytes, 32 more for each value and 320 for each object.** A list of 100,000 small numbers has 0.2 MB as text, and its weight is 3.4 MB. A text is one value. In an answer, the names of the fields count too, and a field about the schema (`__schema` and `__type`) can count for 160 instead of 32.

- An answer with 503 is about this moment, and the same request can work a few seconds later. All others stay. Send less at once, or put large data into [an attachment](#attachments).
- The first 64 KiB of each request are free, so small requests go on while the object works at large ones.
- A request above 1 MiB can wait up to 30 seconds for others before it gets the answer 503. A smaller one gets it at once.
- A client that sends nothing for 10 seconds in the middle of a large body loses its place, and gets status 504 with `REQUEST_TIMEOUT`.
- **A push can weigh more than the 5 MiB**, because the server reads it [in pieces](#large-pushes). Only one operation of it with its envelope must fit.
- The body and the answer of a package route count only with their bytes, and so do the answers of the MCP tools. If packages ask for documents, the server also does this for one call after the other.
- **The largest document fits into an answer**, over HTTP, an event stream and a WebSocket. An answer with several large documents may not. Ask for fewer of them, or select fewer fields. If a field with the error `ANSWER_TOO_LARGE` can be null, the others keep their values. How many of them have a value depends on the order in which they run, and it can be none.
- **A list can have fewer items than its `limit`, and still say `hasNextPage`.** Follow the cursor, and do not count the items. The first item of a page always fits, so a document that a peer made larger does not stop a list.
- **An edit can be done although its answer has no place.** It then has the code `ANSWER_TOO_LARGE` and not `SERVER_BUSY`, and its message says that a change can be done already. A route without GraphQL says this for each request with `POST`, also if it only reads. Read the document before you send the edit again. An edit that asks only for the `id` does not have this problem.
- An answer keeps its place until the client has it. A client that takes less than 1 MB in 60 seconds, while the server waits for it, is cut off within two minutes.
- The object loads one document or page after the other, so many large queries at the same time take longer.
- You can change the limits of jobs and states with `maxActions`, `maxJobBytes` and `maxStateBytes` in [`node.limits`](operations.md#job-and-model-limits). The state and an edit can always have half as much again as `maxStateBytes`. The 5 MiB for requests are fixed. **An object with higher limits can end during an edit**, so measure them with your own documents.
- A document that a peer made larger elsewhere does not take the operation that goes over the limit. It becomes a [dead letter](operations.md#repair-one-document-of-a-channel), and other documents go on. A state that is larger already can still get smaller, with edits of up to 512 KiB. You can also delete such a document and change its permissions.
- Only what the model keeps counts for the state of a document, so its `global` and `local` scope. The nodes of a `powerhouse/document-drive` do not count, because the server keeps them apart.

**The object starts again when it holds more than 80 MB and nobody uses it.** A program in WebAssembly never gives memory back, so one large edit would otherwise stay for as long as the object lives. The object waits until no request, no answer and no WebSocket is open, all due work is done, and no step of a workflow runs. The next request starts it, as after a sleep. The log then has the line `The server starts again, because it holds`. This is no crash, and everything that got an answer is stored. A request that comes in this moment can get status 503 with `SERVER_RESTARTED`. An object with a client that never leaves keeps its memory.

#### Large pushes

A TypeScript peer sends what it wrote offline in pushes of up to 10,000 operations, and one long job can make a push larger. **If you do not set `server.limits.maxBodyBytes`, such a push can have 50 MiB and 100,000 operations**, as on a native server. A push above 1 MiB, or with a larger [weight](#memory) than a request can have, goes into the database of the object first, and the server reads it from there in pieces. The answer comes when all operations are stored, and it is the answer of a native server. The object applies the operations after it.

- If you set `maxBodyBytes` or `routeBodyBytes`, a push has that limit too.
- One operation of a push can have as much as any other body, so 4 MiB, and the same [weight](#memory). An envelope can have 64 KiB besides its operations, and all of them 16 MiB. A push with more gets status 413, and nothing of it is stored.
- **The object takes three large pushes at the same time, and one of each caller.** The third place is only for callers with an account. The next one gets status 503 with the code `SERVER_BUSY` and the header `Retry-After`. The object gives the same answer while it still applies the last large push. Peers in TypeScript and Rust wait and send again.
- If the object ends before the answer, it stores nothing of the push, and the peer sends it again. If it ends after the answer, it continues with the operations at the next start.
- `server.requestSeconds` counts from the last progress. So a large push can take longer than 60 seconds, but a client that needs more than that for 1 MB of it gets status 504 and loses its place.

## Several objects

One object runs on one thread, and its database can have 10 GB. A larger server can have several objects behind one address. **Start with one.** It needs less memory and fewer calls of the platform, and you can add others later without a move. To get four objects, set this in `wrangler.jsonc` and deploy:

```json
"vars": { "PH_SWITCHBOARD_OBJECTS": 4 }
```

- **The first object is the one that you had before.** It has the name of `PH_SWITCHBOARD_NAME`, and keeps its documents. The others have this name with `-2`, `-3` and so on, and are empty at first.
- **Each drive lives in one object, with all its documents.** The server selects the object when somebody makes the drive, by the hash of its ID. With 4 objects, each one gets about a quarter of the new drives. Documents without a drive are in the first object.
- **The first object also has what all of them share:** the groups, the accepted credentials, the packages, the Connect site, and the drives, peers and workflows of the settings.
- **You can only increase the number.** With a lower one, nobody would find the drives of the last objects, so the server does not start then.

### What a client has to do

Usually nothing. All objects have one address, and the server finds the object of a document. A few requests need the drive. A client names it in the header `Drive-Id`, or as `drive-id` in the query of the URL. **It is also faster**, because the request then goes directly to its object, and not first through another one.

| Request | Without the drive |
| --- | --- |
| Queries and mutations of documents, also over MCP | The first object finds the documents and gives the request to their object |
| `findDocuments` for a type, and `getDrives` | The first object asks all of them. The pages have the documents of one object after the other |
| `find` in the code of a package, for a type, for `ids` or for `slugs` | The object of the code asks all of them, with the same access as in its own object. If the request names a drive, or the socket of a subscription does, only the object of this drive is searched |
| Links to a drive, and sync peers of it | They work. The answer of `/d/<drive>` has a GraphQL address with the drive |
| Subscriptions | Status 400 with the code `DRIVE_NEEDED`. Open one for each drive |
| Upload of a file | Needs the drive or `documentId` in its JSON. **The attachment client of TypeScript sends neither**, and gets status 400 with `DRIVE_NEEDED` |
| Download of a file | Works, because it always names the document |
| Webhooks and other pages of [workflows](#workflows) | Reach the first object only. Add `?drive-id=` to the address for a workflow document in another one |

A request can also get one of these answers. **`DRIVES_APART` and `WRONG_OBJECT` come only for documents that the caller may read.** For another one, the answer is the same as for a document that does not exist.

| Code | Status | Meaning |
| --- | --- | --- |
| `DRIVES_APART` | 400 | It names documents of several objects, or it has a list such as `findDocuments` and names a document that is not in the first object. Send one request for each drive, and the list alone. There is no job and no relation between them |
| `WRONG_OBJECT` | 421 | It names a drive, and a document that is not in the object of this drive. Groups, credentials and packages need a request without a drive |
| `TOO_MANY_NAMES` | 400 | It names more than 1,000 documents, jobs and channels. The server would have to look for each of them, so it reads nothing and refuses the request. Send several requests |
| `wrong-shard` | 421 | No object has the drive, as [on a server of several](operations.md) that lacks it |
| `TRUST_UNAVAILABLE` | 503, or 200 with this code in `errors` | The object needs another one for this decision, and gets no answer. It can be a group, a stored credential, or whether a new ID is free. Try again, and keep the credential |
| `DRIVE_MOVING` | 503 | The drive [moves to another object](#move-a-drive). The server did nothing for this request, so send it again. With `jobId` or `documentIds` in the error, the status is 200 and [a part is done](operations.md#an-outage-of-the-database) |
| `SERVER_BUSY` | 503 | The Worker in front looks for the drives of 100 other requests at the moment, or of 25 from the same IP address. A request for a drive that it knows still works. Try again |
| `OBJECT_UNAVAILABLE` | 503 | One object gives no answer, for example within 10 seconds, and it can have one of the documents. Try again. **The server never guesses**, so it does not say "not found" and does not create a document a second time |

**IDs and slugs are unique in the whole server.** Before a document gets one, its object asks all others. So a new document needs an answer of each object, and it does not matter which way the document comes: from a client, a sync peer or a package. A document that another object already has is refused with `DocumentAlreadyExistsError`. For a sync peer, this is a dead letter with the reason, and its other documents go on. **Only a sync peer can bring a slug twice**, because its document has the slug already. Both documents then stay, and a request with the slug can find each of them or fail with `DRIVES_APART`. Use the ID, or give one of them another slug.

**The Worker in front remembers for 3 seconds that nobody has a drive.** If a client asks for a drive before somebody makes it, the request can fail for so long after that. An edit over HTTP through the same instance of the Worker ends this at once, and one over a WebSocket does not.

### Permissions

**Each object checks each request itself**, with the credential of the caller, also if another object sent it. The objects ask each other only over a method that the platform gives to no client.

- An object reads a [group](operations.md#change-a-group) from the first one when a decision needs it, and asks again after 2 seconds. **So a member that you remove loses access everywhere within about 2 seconds.** The same holds for a credential that you revoke.
- An object stores how far its copy of a group is. After a start it asks only for the newer changes, and gets many groups in several answers. If one group fails, only the documents that name it wait.
- If the first object goes back to an earlier backup, a copy can have changes that it does not have. The object then removes the copy and takes the whole group again. Until this is done, it refuses what needs the group.
- Without an answer of the first object, the others refuse everything that needs a group or a stored credential. The rest goes on.
- You change a group only without a drive in the request. The other objects have a hidden copy.
- Objects without requests ask nothing, and can sleep.

### Run it

- **Commands with `--url` reach the first object.** Add `/objects/2` to the address for the second one, for example `ph-rs doctor --url https://team.example.org/objects/2`.
- **A backup has one object.** Without a number, `ph-rs backup` refuses to make one, because it would miss the others. Make one for each object, soon after each other: they are not from the same moment. To [restore](#restore-into-a-worker) them, take a new `PH_SWITCHBOARD_NAME` with the same number of objects, and each archive into the object with its number.
- Packages install on the first object, and the others follow at once. If one does not, `installPackage` gives an error that says so, and the object tries again by itself.
- Make no backup of either object while [a drive moves](#move-a-drive). It could miss the drive, or have it twice.
- Limits such as `attachments.maxTotalBytes`, the database size, the metrics and the analytics are for each object.

### Move a drive

If one object has more work than the others, an administrator can move a drive with all its documents. People can work in it meanwhile.

```graphql
mutation { moveDrive(driveId: "<drive>", toObject: 2) { state } }
```

The number is the one from `/objects/2`, and the first object is 1. The answer comes at once, and `driveMove` tells how far the move is:

```graphql
{ driveMove(driveId: "<drive>") { object toObject state documents copied error } }
```

| State | What happens | For clients |
| --- | --- | --- |
| `RESTS` | No move | |
| `PREPARING` | The files go to the other object | Nothing changes |
| `COPYING` | The operations go over | They can read. A write gets status 503 with `DRIVE_MOVING`, and works when the client repeats it. So does an upload into any drive of the old object |
| `SWITCHING` | The other object takes over | Reads get this answer too, for a moment |
| `CLEANING` | The drive is in its new object. The old one erases it | They work with the new object |
| `UNDOING`, `FAILED` | The drive stays where it was, for the reason in `error` | Nothing changes |

- **No accepted write is lost, and none is there twice.** Either object can end at any moment. The next start continues the move.
- If the other object gives no answer for about 30 seconds, the move ends, and the drive takes writes again. The same mutation begins a new one. After an end in `SWITCHING` or `CLEANING`, the server tries again until it works.
- `cancelDriveMove` leaves the drive in its object, until the state is `SWITCHING`. The state is `FAILED` when it has done so. Repeat it if the object ended before that. It also removes the note about a move that failed.
- Drives move one after the other. An object that does not answer holds up the drives for other objects only for a part of the time.
- **Deploy no version without `moveDrive` while a drive moves**, also not with `rollback`. It does not know the move, and could show the drive in both objects.

**These move with the drive:** its documents with their operations, signatures, slugs and relations, the permissions of the documents, the marks of erased documents, the files, and how far each processor of the drive is. No processor of the drive gets an operation twice.

**These do not:**

- **Open connections.** Subscriptions end with `DRIVE_MOVING`, and WebSockets with the code 1013. The client connects again. Sync peers register again by themselves, and compare the drive once.
- **Uploads that are not complete**, and open uploads that name neither a document nor a drive. The client begins again.
- A file that is more than an hour old and that no edit names yet. A client that sends such an edit later has to upload the file again.
- The status of old jobs, also by their ID, and the analytics of the old object.
- Rows that a processor keeps about other drives. A processor that is not made for each drive gets the operations in the new object as if they came from a sync peer.

**The move does not begin if something would be lost.** The error says what to do. This is so for:

- a drive with a group, a workflow or a connection, or with a document that is also in another drive
- a drive that the settings name in `node.drives`, or that this server gets from another server
- a drive with operations of a peer that wait for a decision of the operator
- a drive for which a processor failed, or for which a package keeps [tables](#tables-of-packages) in the first object
- a drive of the first object, while a package that can have tables does not run there. The error names the package. If the server still starts it, the error has the code `SERVER_BUSY`, so send the same request again later. Otherwise repair the package or uninstall it
- a drive with so many documents that the list of their IDs is larger than 1 MB, so about 12,000

These parts do not work with several objects:

- `ph-rs cloud move`, and a `rollback` that has to take the store back.
- [Tables](#tables-of-packages) and host plugins in the objects after the first one. Code of packages runs there with the documents of its own object, and only [`find`](#what-a-client-has-to-do) searches the others.
- `documentChanges` and `userDocumentPermissions` for all drives in one request.
- The settings `privacy`, `authorization.ownerClaim` and `authorization.offlineCredentials`. The server does not start with them.

In our test, the first page of 100 from 500 documents in two objects needed 16 ms, and the last one 5 ms. A new document needed about 4 ms more than with one object, because its object asks the other one. Reads and edits with a known drive ask nobody, except about a group or a stored credential after 2 seconds. A drive with 500 documents moved while four clients wrote, and none of them waited longer than 3 seconds.

## How it works

- **The Worker in front has no state of its own.** It answers for [the pages of the Connect site](#the-connect-site), and gives each other request to the object with the configured name, or to the one of [several objects](#several-objects) that has the drive. A caller cannot choose the object. It removes the headers `Forwarded`, `X-Real-IP` and all `X-Forwarded-` ones of the caller. The server then takes the address of the client from `CF-Connecting-IP`, which the platform writes.
- **Requests and answers are streams**, also server-sent events. The platform tells only at the next write that a client left. The Worker in front writes at least every 15 seconds, so a closed event stream can keep its place for that long.
- **Each object has its own instance of the program.** The platform can put several objects into one isolate, but the storage of one must never serve another.
- **An error that the program cannot survive ends the object.** The waiting requests get the status 503 with the code `SERVER_RESTARTED`, and the next request starts a new object. An edit that got this answer may be stored. Read the document before you send it again.
- **Background work needs no request.** It runs after each request and when the [alarm](#the-alarm) of the object comes. It deletes old job receipts, asks peers for changes, continues workflows, brings processors up to date and does [what a start leaves for later](operations.md#what-a-start-does). One round ends after 30 seconds at the latest, and the next alarm does the rest. A peer that does not answer can keep the object awake for this time, but it holds up no other work.

### Old operations

The platform permits 10 GB for the database of an object. **A Worker with the bucket `PH_ATTACHMENTS` moves old operations out of the database**, so a server can have a longer history. Nobody has to start this, and it has no setting. Every request, peer and backup still gets the whole history.

- **An operation moves after about 7 days**, counted from the day when this server got it. It stays longer if a peer or a processor has not read it yet, but at most 30 days.
- **The current state of a document never needs the bucket.** Everything after the last [keyframe](operations.md#clean-up-keyframes) before the new operations stays in the database, and so does the last operation of each scope. So reads and edits are as fast as before, also an edit from somebody who was offline for some days. A document with fewer than 100 old operations stays as it is.
- The server reads a file when somebody asks for old history: a query for old operations, a new peer, an edit that is older than the ones in the file, an operation that somebody sends again, or a processor that begins again. This takes some milliseconds more.
- **If the bucket does not answer, such a request fails** with status 503 or an error that the client can try again. It never returns a history with a gap. The server checks the digest of everything that it reads, also before it deletes the operations from the database.
- The files are in the folder `segments/<id of the object>/`. Each one has up to 1,000 operations of one document, compressed with gzip. The server reads only the part of a file that it needs. Its name does not show the document. No route gives these files to anybody.
- **Never delete or change these files, and set no lifecycle rule for the folder.** The database does not have their operations any more.
- An [erasure](#analytics-privacy-and-the-ai-gateway) deletes the files of the document before it is complete.
- **Do not remove the bucket from the deployment.** The server then still starts, with an error in its log. Current documents work. Requests for old history fail until the bucket is back, and the erasure of a document with files does not end.
- If you take the database back to an earlier moment, the operations return into it, or their files are still there. The folder can then have some files that the server does not know. They do no harm, and the erasure of their document deletes them too. But a document that was erased after that moment comes back without its files, and a request for its old history fails. Erase it again. If you then go forward to the later moment, the server can have deleted files meanwhile that this moment needs, and nothing brings them back. So make a backup with `ph-rs backup --url` first.

In our test, 100,000 operations needed 117 MB in the database. After 90,000 of them had moved, it had 13 MB, and the files had 44 MB. The space is free at once: the platform counts only the pages that the database uses.

A Worker without a bucket keeps everything in its database. If you add the bucket later, its old operations move there then.

### A database that is nearly full

| Size | What the server does |
| --- | --- |
| From 7 GB | `/ready` still answers with 200, and its text has the size. Each start of the object writes the same line to the log. Without a bucket, the line says that all old operations stay in the database |
| From 8 GB | Old operations move about every 6 hours, usually for the first time within 6 hours of this size. Everything moves that each peer and processor has read, and everything else after a day. The operations after the last keyframe still stay, and so does a document with fewer than 100 old operations |
| From 9.5 GB | The server takes no new documents. The request fails with `StoreFullError`, whose text says what to do. The documents that are there can still change. A new document from a peer waits as a [dead letter](operations.md#repair-one-document-of-a-channel). A drive of the settings that does not exist yet is left out, with a warning in the log, and the next start with room creates it |
| 10 GB | The platform refuses every write, also edits |

To make room, [erase documents](#analytics-privacy-and-the-ai-gateway) that nobody needs. A deleted document still has its whole history, so only an erasure gives its space back. Give new documents to another server, with another `PH_SWITCHBOARD_NAME`.

**The documents of peers that wait need space too.** Their operations are in the database, so a peer that sends many new documents can still fill it up to 10 GB. Make room soon.

When there is room again, each start of the object tries all waiting documents. To do it at once, use `syncResetChannel`, or `syncRequeueDeadLetter` for one of them. A channel lists only 100 dead letters, but more documents can wait.

### Attachments

The bytes of a file are in an R2 bucket, and everything else about it is in the database of the object. The routes, the rights and the [settings](operations.md#attachment-limits) are the ones of a native server. `attachments.directory`, `attachments.bucket` and `attachments.s3` are refused, because the binding `PH_ATTACHMENTS` names the bucket.

- **The bytes of a client never go through the object.** The object checks the account, the reservation and the limits, and gives the Worker in front an order for one name, one size and one digest. The Worker in front streams the body into the bucket and reports the end. The object checks this report before it accepts the file. A download works in the same way. Neither of them holds more than 5 MB of a file, and `server.limits.maxBodyBytes` does not count here. If the object ends in the middle, the upload goes on with the next one.
- **An upload that fails leaves no bytes.** A wrong digest or size gets status 422, and a client that stops gets nothing stored. The reservation stays open until its time ends, as on a native server, so the client can try again. If the Worker in front ends in the middle, background work removes the rest after that time. Until then the upload counts for the limits of the bytes.
- **With the policy `OPEN`, everybody on the internet can store files in your bucket, and you pay for them.** All callers without an account together can store 1 GiB. `attachments.maxAnonymousBytes` changes this, and `0` turns the limit off. No other limit for the bytes is on by default. Set `attachments.maxTotalBytes` for the server, `attachments.maxAccountBytes` for each account, and `attachments.unusedDays`, which removes files that no document uses. The callers without an account also share `attachments.maxOpenReservations`. Set `authorization.requireAuthenticatedCaller` if only accounts may use the server.
- **The platform limits the body of a request**, to 100 MB on its smaller plans. A larger upload fails before it reaches the server. A file that the server copies from a [peer](operations.md) does not have this limit, only the one in `attachments.maxBytes`.
- Announce the size of an upload, in the reservation or as `Content-Length`. The TypeScript client does this. Only 8 uploads without a size can run at once in one isolate, and the next one gets status 503.
- The server copies files to and from native servers and other Workers, in both directions.
- The attachment client of TypeScript downloads with signed links. As on a native server, these need the secret `PH_ATTACHMENT_URL_SIGNING_SECRET`.
- **The bytes of a removed file stay for 35 days**, because you can take the database of an object back to any moment of the last 30 days. Then its files are still there. Once a day the server compares the bucket with its database and deletes files that are older than 35 days and that it does not know.
- **The erasure of a document deletes its files at once**, if no other document uses them. If you take the database back to a moment [before the erasure](#analytics-privacy-and-the-ai-gateway), the document returns without these files. Erase it again.
- Each object has its own folders in the bucket, `files/<id of the object>/`, `packages/<id of the object>/` and [`segments/<id of the object>/`](#old-operations), so several can share one. Write into the first two only to [move a store](#the-attachments-of-a-moved-store), and never into the last one. Set no lifecycle rule for them.

### Analytics, privacy and the AI gateway

They have the settings and the rights of a native server. Three things are special here:

- **An erasure goes in small steps.** The document, its history and its files are gone for everybody at once. Background work then deletes the operations, 500 in one transaction, and goes on at the same place if the object ends, at most a minute later. See [erase documents](operations.md#erase-documents).
- **The recovery of the platform still has an erased document for 30 days.** You can take the database back to any moment of this time, and nobody can remove one document from that. The field `recoverableUntil` of `erasureRequest` has the time after which no copy is left. Name this time when you answer a request of a person.
- **`ai.demoKeyFile` is refused**, because a Worker has no files. Put the key into a secret, and its name into `ai.demoKeyEnv`.

`privacy` needs the secret `PH_PRIVACY_DEPLOYMENT_SECRET`, and `ai` needs `PH_WORKFLOWS_SECRETS_MASTER_KEY`. `ph-rs cloud deploy` asks for the secrets that your settings need.

### Subscriptions while the object sleeps

The platform unloads the program about 10 seconds after its last work, and holds the sockets of the clients meanwhile. The next request, message or alarm starts the program again. **A client does not notice this.** It gets each event once and does not connect again.

- **WebSockets** use the same address and both protocols of a [native server](applications.md). The refusals before a socket opens are the same too.
- **Event streams** end in the Worker in front, which has a socket to the object for each of them. So they do not keep the object awake either.
- **A subscription of a package keeps the object awake while it is open**, because its state is in the code of the package. The platform counts this whole time. Close such a subscription when nobody looks at it.
- **Only subscriptions begin again after a sleep.** The object keeps each until one side ends it. It never keeps a query or a mutation, so none of them can run twice. The object stays awake until its end instead.
- The object keeps who the client is and the headers that resolvers can read, **but never its token**. This is with the socket, or in the table `ph_worker_sockets` if it is larger than 16 KB. A copy of the database for another server must not have this table.
- **The server checks the credential before each event**, after each start, when a credential or a permission changes on this server, and at the end of the token. A client that has lost its credential gets no event. Its socket closes with 4403, and an event stream ends with the error `UNAUTHENTICATED`.
- The first check after a sleep always asks the Renown service. While the object is awake, an answer counts for the time in `node.renown.cacheTtlMs`, which is one minute by default, as on a native server. If the service revokes a credential and nothing happens on the server, the socket can stay open for longer, but it gets no event.
- The platform answers `{"type":"ping"}` without the program. The server sends no pings of its own. A ping with a `payload` wakes the object.
- A client that reads too slowly gets the error `SUBSCRIPTION_LAGGED` after 1,024 missed events, as on a native server. A client that takes nothing for 10 seconds over a WebSocket has to connect again: its socket closes with 1012. An event stream keeps the object awake while its client is slow, and breaks off after one minute.
- **After an error that ends the program, all sockets close**, and the clients have to connect again and read what they missed. So a subscription that ends the program cannot do this again at the next start. A new version of the Worker closes them too.

A client that has not signed in yet keeps the object awake for up to 10 seconds. Then the server closes it.

### The alarm

An object has one alarm. The platform wakes the object at its time, also after the program or the machine ended.

- **Each commit makes sure that an alarm comes within 5 seconds**, or within 10 seconds while the work of an alarm runs. This happens in the same step that stores the data. So an accepted edit always gets its result, even if the server ends right after the answer.
- After the work, the alarm moves to the time when the next work is due, for example the next exchange with a peer. An object without such work has only one alarm in an hour, which deletes old receipts. It sleeps in between.
- The database keeps the due times, so a start does not run everything again. After an error, work waits 10 seconds, and then twice as long each time, up to an hour. Other work goes on.
- [Workflows](#workflows) with a schedule or a pause go on at their time.
- If the server does not start, for example because of a wrong secret, a waiting alarm tries again every 10 minutes.
- An edit that comes alone changes the alarm twice. The platform counts each change as a written row.

### Other Switchboards

The server exchanges documents with [other servers](operations.md#enroll-a-client-and-synchronize-a-private-drive) as a native one does, also with another Worker: with each peer in `peers`, with the drives in `node.drives` that have a `remote`, and with those of `addRemoteDrive`.

- **A quiet peer waits longer.** After an exchange with changes, the next one comes after `peers[].intervalMs`, 2 seconds by default. Without changes, the pause is as long as the time since the last change. So it doubles, up to `peers[].idleMs`, one minute by default. The object sleeps in between. Attached files that are still missing do not wait for this pause. An edit on the other server can need this time to arrive here. Set a smaller `idleMs` if that is too long, but an object that never rests for 10 seconds never sleeps, and the platform counts all of that time.
- **An edit here goes out at once**, also in a pause. More edits within `intervalMs` leave together. An edit of a document that the peer does not get changes nothing.
- **Each start asks each peer once**, for example when a request wakes the object, unless the peer did not answer before.
- **At most four exchanges run at the same time.** The others wait for a place.
- **A server that does not answer holds up nothing.** This server starts and works without it, and tries again like [other work after an error](#the-alarm): after 10 seconds, and then after twice as long each time, up to an hour. A start or an edit does not shorten this pause.
- **The configuration needs the compatibility flag `global_fetch_strictly_public`**, which `ph-rs cloud init` writes. Without it, a Worker cannot reach another one in the same zone, for example two under one `workers.dev` name. The log then names the error 1042. The same error comes when no Worker runs at the address.
- A start is no news for the peers. They negotiate again only after `ph-rs restore`, or a change of the version, the models, the replay rules, the limit for a request or the keys in `authorization.purgeAuthorities`.

### TypeScript clients

Connect and other TypeScript clients work with a Worker as with a native server, also over a sleep and after an end of the object. [The matrix](interop.md#typescript-peers-and-the-hosts-of-a-server) names each case and its test.

- **An open Connect with a synchronized drive keeps the object awake.** Its Reactor asks for news every 2 seconds, so the object never rests for 10 seconds, and the platform counts all of this time. After the last page closes, the object sleeps.
- **An online Connect does not.** It has no Reactor and waits on a WebSocket, which stays open during a sleep. Use the [mode `remote`](connect.md#select-a-deployment) if pages stay open for long and nobody needs to work offline.
- Set `server.publicUrl` to the address that the browser uses if a proxy is in front of the Worker. Links and the check of the origin use it.

### Workflows

[Workflows](operations.md#run-the-first-workflow) run in the object, with their schedules, pauses, retries, webhooks and approvals. They need no request: the [alarm](#the-alarm) wakes the object for the next one.

- **A run survives the end of the object**, because the database has each step. If the object ends in the middle of a step, the run goes on after a minute, when nobody can still work on it.
- **A run that waits costs nothing.** While it waits for a time, an approval or a callback, the object can sleep. The page of an approval and the link of a callback wake it.
- **A synchronous webhook gets its answer from the same object.** Its run begins at once, and the end of the run wakes the request. The object stays awake for that time.
- **The test of a webhook in the editor waits in the memory of the object**, as long as its request is open. If the object ends meanwhile, start the test again.
- **One attempt of a step takes at most 10 minutes**, also if the step or [`workflowLimits`](operations.md#workflow-limits-and-addresses) permits more. The error of a longer step tells both numbers. A native server permits a day. The object stays awake for the whole step, and the platform counts this time. Divide longer work into steps, or let the other server call back and wait for it.
- The keys of webhooks and all other values of the vault are encrypted in the database. This needs the secret `PH_WORKFLOWS_SECRETS_MASTER_KEY`, because an object has no disk for a `secrets.key`. A server that runs workflows does not start without it, and `ph-rs cloud deploy` tells when it is missing. Make one with `openssl rand -hex 32`, and keep a copy: without this key nobody can read the vault again.

### MCP tools

`/mcp` has the [tools for MCP clients](operations.md#mcp-tools), and [`ph-rs mcp --url`](operations.md#connect-an-mcp-client-over-stdio) connects a program to it. Each request stands for itself, so a client notices nothing if the object ends or sleeps between two of them.

- **The tools only read until you set `mcp.allowWrites` to `true`**, because a Worker always has a public address. The variable `PH_MCP_ALLOW_WRITES` has no effect here. Each caller still needs the permission for the document. `"mcp": false` turns the endpoint off.
- `addRemoteDrive` connects a drive of another server, also after the next start. The alarm wakes the object for each exchange with that server. With the policy `OPEN`, nobody can use this tool here.
- `fireWorkflow` waits for the end of the run, but not longer than [`server.requestSeconds`](settings.md#server) permits. The object stays awake for that time.

### Logs, metrics, traces and error reports

**The log has one JSON object in each line**, so Workers Logs and `wrangler tail` can filter by its fields:

```json
{"level":"info","message":"POST /graphql 200","method":"POST","ms":12,"route":"/graphql","status":200,"target":"ph_worker::request"}
```

- `level`, `target` and `message` are in each entry. `target` is the part of the server that wrote it.
- **Each request has one line** with the target `ph_worker::request`. The object writes it. For the bytes of a file, and for a request without an answer from the object, the Worker in front writes it. `ms` is the time until the answer began, and the clock of the platform stands still while code runs.
- `route` is the pattern of the route and never the path, because the path of a webhook is a secret. No entry has a header, a query or a token.

**`/metrics` works as on [a native server](operations.md#scrape-the-metrics)**, for an administrator or with the token of `PH_METRICS_TOKEN`. An object starts after each sleep, so it keeps its counters in the database. It writes them at the first work after a start, once a minute while it works, and one second after the last work. An object that works every few seconds waits five seconds instead, so that not each request costs a row. A write is one row.

- **An object that is killed loses the counts since its last write.** That is a minute at most, or the time of the present work if this is longer, for example a slow step of a workflow. The documents are safe.
- After a panic or a kill, the server writes its start at once. So `powerhouse_starts_total` also grows if each start ends early.
- Each question wakes the object. If a scraper asks more often than every 10 seconds, the object never sleeps.
- `server.metricsAddress` is refused, because a Worker has only one address.

These values exist only here:

| Name | Value |
| --- | --- |
| `powerhouse_database_size_bytes`, `powerhouse_database_limit_bytes` | The size of the database, and the 10 GB that the platform allows |
| `powerhouse_database_rows_written_total` | The rows that the platform charges for, with the changes of the alarm |
| `powerhouse_starts_total` | Starts of the server, also after each sleep |
| `powerhouse_memory_restarts_total` | The starts among them because the object [held too much memory](#memory) |
| `powerhouse_alarm_delay_seconds` | How late the last alarm came |
| `powerhouse_careful` | 1 while the server is [careful](#work-that-ends-the-server) |

**From 7 GB on, `/ready` has a line about the size of the database**, and still answers 200. [A database that is nearly full](#a-database-that-is-nearly-full) has the later steps.

**Metrics and traces go to an OpenTelemetry collector** if `telemetry` is in the settings, and error reports go to Sentry if `SENTRY_DSN` is set. They have the [settings and the content](operations.md#metrics-traces-and-error-reports) of a native server, with these differences:

- The server sends them as JSON over HTTPS. After the first work it sends at once, then in the interval of `telemetry.intervalMs`, and one to five seconds after the last work. An object that nobody uses sends nothing and sleeps.
- **Metrics have delta temporality**: each export has only what happened since the last one. A collector for Prometheus needs the processor `deltatocumulative`.
- The numbers of the table above are gauges there, with the same names but without `_total`.
- A collector that does not answer costs a warning in the log. The data waits in the memory for the next export, and gets lost if the object sleeps before.
- The report about a panic leaves with the next start, before the server takes requests. It has the place in the source and never the text. A start that fails is only in the log.
- A service for error reports that does not answer gets a pause of a minute. At most 100 reports wait for it in the memory.
- `reactor.catchup.consumer_lag` is absent, and no report tells that the isolate of a package ended. The log does.
- Store the DSN with `npx wrangler secret put SENTRY_DSN`.

The memory telemetry of the inspector is refused, because a program cannot see the memory of its isolate. The dashboard of the platform shows it.

### Work that ends the server

A panic in the reducer of a model, or work that needs more than the 104 MiB of the program, ends the whole object here. On a native server a panic ends only one task. The edit is accepted already, so the next start would run it again and end again. The server gets out of this by itself:

1. Two starts in a row that find unfinished work make the server careful. It then runs one job at a time and stores its name before it begins. `/ready` shows this in its text, and still answers 200.
2. A job that then ends the server two more times fails with `EXECUTOR_CRASHED`. This is the fifth start at the latest. All other documents take edits again, and so does the document of this job.
3. Background work that does this waits for an hour, and then twice as long each time, up to a day. The steps of all workflows count as one such work, so no run goes on in this time.

The server is careful until it has done all work that is due.

**Only an error of the program itself counts, and only for the work that ran at that moment.** A job that waits is not to blame for a request that fails beside it. The platform also ends healthy objects, for a new version or a move, and then no job is to blame. But the server cannot see the difference to an isolate that needed more than its 128 MB, for example with two busy objects in it. So a job also fails if the server ended 10 times without a reason while it ran in the careful mode.

An administrator can ask for the last 20 of them:

```graphql
query { inspection { crashes { careful starts setAside { kind name documentId reason at } } } }
```

An administrator is an account in `authorization.admins`, also with the policy `OPEN`. On a server without such accounts, nobody can ask. The person who runs it finds the same in the [log](#logs-metrics-traces-and-error-reports): filter by the target `ph_reactor::careful`. The message is `this work ended the server 2 times and is set aside`, with the reason behind it and the fields `kind`, `name` and `document`.

Correct the model before you send the edit again.

## Models of packages

The server runs the models of packages inside the object, and only the last kind of this table in another program:

| Model | How it runs |
| --- | --- |
| Rust | Compiled into the program |
| WebAssembly | In the interpreter of the program |
| JavaScript or TypeScript | As one file in QuickJS, a second WebAssembly module of the Worker |
| JavaScript or TypeScript that needs Node | In [the companion](#models-that-need-node), only with `extensions.companion` |

The model cases of the [contracts](../contracts/README.md) give equal states and hashes in all of them. The engine of JavaScript is the one of a native server with QuickJS, in the same version. [Some functions differ from Node](packages.md#run-a-typescript-model-without-node), so write cases for your reducers.

- **A model in TypeScript must be [bundled for QuickJS](packages.md#run-a-typescript-model-without-node), or the server needs a companion.** Without one, a package whose models need Node is set aside. The log and `/ready` name it, and its documents can only be read.
- **A model has no network, no files and no clock of its own.** `Date` gives the time of the action, and the time zone is UTC. This is not so in the companion, where a model has all of Node.
- A Rust model can only become part of the program in a build of your own. Its crate must not export the functions of a WebAssembly model, so leave out the feature `guest` of `ph-model`.

### Limits of a model

The clock of an object stands still while code runs. So the server counts the work of a JavaScript model and does not measure its time.

- `node.modelLimits.callSeconds` still sets the limit of a call. One second means 20 million units of work, and the default is 2 seconds. A unit is not always equally long: endless loops of different kinds ran for 0.1 to 2 seconds for each second of the setting. The functions of the engine count too, for example a search in a long text.
- **A model can use at most 32 MB**, also if `node.modelLimits.workerMemoryMb` is higher. A model that needs more ends before the program does, because both share the 128 MB of the isolate. In our tests this was enough for a document of 0.5 MB, but not for each edit of one of 1.5 MB.
- A call that needs too much fails with the same error as on a native server, and stores nothing. The next call gets a new engine. The object goes on.
- Each file of models has an engine of its own, with 10 to 15 MB after the first call. Engines that wait keep 24 MB together. The server closes the ones that waited longest, and starts them again when they are needed. That takes about 0.1 seconds.

### Pieces of workflows

Install a [workflow piece](packages.md#use-a-published-workflow-piece) as [each other package](#install-a-package), also from the public registry of npm:

```sh
ph-rs install @activepieces/piece-slack@0.24.8 --registry https://registry.npmjs.org --piece slack \
  --url https://docs.example.org --server-token-env SERVER_TOKEN
```

Its actions, triggers and dynamic fields work as on a native server. [All ten of the most used pieces](packages.md#pieces-in-a-worker) run in a Worker.

- **The workflows get a new piece at once, without a restart.** Triggers keep their position when you replace a piece. If you uninstall it, they lose it, and its workflows cannot start.
- **A piece needs the workflow runtime**, and so an administrator and the key of the vault. Without them, `installPackage` refuses it.
- **While a piece starts, its workflows wait.** This happens after an update of the Worker, because the server then asks each piece again what it offers. Runs that need the piece go on when it is there. If it fails, `/ready` names the package, and the server tries it again by itself. Triggers and deliveries stay until then, and new runs wait.
- **A step sees only the connection that it names.** No other piece shares its isolate. The server writes nothing that a piece prints into the log, because it could be the token of a connection.
- **A piece reaches only [public hosts](#the-network-of-a-package)**, and `workflowLimits.allowAddresses` and the `allowAddresses` of a package have no effect. Limit it further with `extensionNetwork`.
- **Three steps with a piece work at the same time**, also in one package. The next step begins when one of them ends, and the wait does not count for its time limit. Triggers and the editor have two places of their own, and wait up to 30 seconds for one.
- **If a step with an effect outside is lost**, for example because the object ended before the answer came, its run fails with the status `INDETERMINATE` for this step. The server never sends such a call twice. [Say what happened](operations.md#settle-a-step-whose-outcome-is-unknown), and run it again.
- **A trigger that polls wakes the object each time**, by default every minute. Set `pollEverySeconds` higher if you do not need that, because the platform counts the time.

A sign-in with OAuth ends at `/api/@powerhousedao/switchboard/oauth/callback` of `server.publicUrl`, where a person confirms it. Register this address at the provider. A [connection document](operations.md#sign-in-with-oauth2) needs nothing else. An app of the settings names a secret of the Worker in place of its file, and the secret has the same JSON:

```json
"workflowOauth": { "apps": [{ "id": "mail", "clients": { "web": "MAIL_CLIENT" } }], "connections": [] }
```

`ph-rs cloud deploy` tells when the secret is missing. The server then starts without this client, and a sign-in with it fails with the reason. The tokens are encrypted in the database.

## Install a package

An administrator installs a package from a registry with one command. This needs no new deployment and no restart:

```sh
ph-rs install @team/boards --url https://docs.example.org --server-token-env SERVER_TOKEN
```

It [bundles the package on your computer](packages.md#install-a-package-in-a-server-without-folders), uploads its archive, and installs it. For a package that is not published, or in a script without `ph-rs`, do the last two steps yourself:

```sh
curl --fail-with-body --upload-file boards.tar \
  --header "Authorization: Bearer $TOKEN" \
  "https://docs.example.org/operator/packages/$DIGEST"
```

```graphql
mutation { Packages { installPackage(name: "@team/boards") { package { name version } } } }
```

`DIGEST` is the digest of the package, and [the archive](packages.md#the-archive-of-a-package) has a fixed form. `ph-rs package bundle . --output boards.tar` writes it and prints the digest.

- **Only an administrator of the server can upload a package**, as for `installPackage`. A caller without a sign-in or without this right gets status 403. The server checks the right again after the last byte, and when the package starts.
- **An upload starts nothing.** The package runs after `installPackage`. The answer of the upload is the name, the version, the digest and the types of the package. `reloadPackages` lists the last upload of each name.
- **The server checks the digest of each file while the bytes arrive.** It refuses a wrong archive with status 400 and the reason, and deletes the files that it stored for it. It checks everything again each time that it reads a package.
- **A package that needs Node is refused at once**, with the reason: a model that runs only in Node, a plugin, or a file that its manifest marks for Node. With [a companion](#code-that-needs-node), only a plugin is a reason.
- **If the server ends** during the upload or before `installPackage`, the old state stays. Send the archive again.
- **An update** is another upload and another `installPackage`. The old version runs until then, and also if the new one does not start.
- **After `uninstallPackage`, the documents of the package are read-only.** A native server refuses this while documents use the models. The last upload stays, so you can install it again, and then edit the documents. `node.strictModels` refuses to remove a package that documents use.
- **A version that is neither installed nor the last upload of its name is deleted after 7 days**, and so are the files of an upload that ended early. If you take the database back to an earlier time, upload the versions again that it had installed then.
- `?registryUrl=https://registry.example.org` notes where the package came from. The list of installed packages shows this address, so it can have no password and no parameters. The server never sends a request to it.
- One archive can have 256 files, 8 MiB for each and 16 MiB together. All installed packages together can have 32 MiB, because they are in the memory of the object.

If the bucket does not answer when the object starts, the server runs without the packages that it cannot read, and `/ready` names them. It tries them again after 10 seconds, and then after pauses that grow up to an hour. Until then their documents are read-only. A document with an edit that the server had accepted and not yet finished stays read-only until the next start of the object.

## Code of packages

Subgraphs, HTTP routes, webhooks, processors, jobs and [workflow pieces](#pieces-of-workflows) of a package run in a [Dynamic Worker](https://developers.cloudflare.com/dynamic-workers/), an isolate that the platform loads while the server runs. [The members that code can use](packages.md#what-package-code-can-use) are the ones of a native server, and the same tests check both. The code also has the same rights: a call of the server gets the ones of its request, and work without a request the ones of the package.

- **The Worker needs the binding `LOADER`** and the class `Gateway` as an export of its main module. The build has both. [Tables](#tables-of-packages) also need the class `Tables`.
- **Each entry must be a bundled JavaScript module** with all that it imports. A source in TypeScript does not run. `ph-rs package bundle` and `ph-rs install --url` make such modules, and add the libraries of the next item.
- **A few libraries must also be files of their own in the package**, because the server uses them together with the code. `library/graphql.js` is needed for `typeDefs` that are not a text, `library/@powerhousedao/reactor-attachments/client.js` for attachments, and `library/@powerhousedao/analytics-engine-core.js` with `library/luxon.js` for queries and listeners of analytics. A package that uses `relationalDb` has `library/kysely.js` and `library/@powerhousedao/shared/processors.js`. Each has all functions of the library as named exports, and the code can import them by the name of the library. Without the file, only these calls fail.
- **Each exported part has an isolate of its own.** So a subgraph and a processor of one package do not share their variables, as they do in [one process of Node](operations.md#processes-of-a-package). Keep shared data in documents.
- The platform can end an isolate at any time. The next call starts it again, with new variables. The calls and subscriptions that were open get an error.
- `extensionEnvironment` gives variables to the code, in `process.env`.
- **What the code writes with `console` is not in the log**, because it can be a secret or a part of a document. The log tells why the code failed. To see the output, run the package on a [native server](operations.md#read-the-output-of-packages).

[Host plugins](#host-plugins), and entries that use modules of Node that an isolate does not have, for example `node:child_process`, need Node. The server leaves them out with the reason. [A companion](#code-that-needs-node) runs both.

`getDocumentModelModule` throws an error, because an isolate cannot wait for an answer inside a function that is not asynchronous. Import the model from the package, or send actions.

### Tables of packages

Subgraphs and processors can keep [tables](packages.md#store-tables) in a PostgreSQL server outside of the platform. The settings name a binding, as they name a variable on a native server:

- `"extensionDatabase": "TABLES"` is one database user for all packages.
- `"extensionDatabases": { "@team/billing": "BILLING" }` gives a package a database user of its own.

**Without one, `installPackage` refuses a package that uses `relationalDb`**, and nothing changes. The bundler finds out whether it does. A package from an older `ph-rs` does not say so, and then only the use of its tables fails. Bundle it again.

1. Make the database user. The next part has the SQL.
2. Make the pool of the platform, [Hyperdrive](https://developers.cloudflare.com/hyperdrive/): `npx wrangler hyperdrive create powerhouse-tables --connection-string="postgres://…" --caching-disabled`. **`--caching-disabled` is necessary.** With the cache, a query can return rows that are up to a minute old. For a pool that you have already, run `npx wrangler hyperdrive update ID --caching-disabled`. The server cannot see this setting.
3. Add `"hyperdrive": [{ "binding": "TABLES", "id": "ID" }]` to `wrangler.jsonc`.
4. If the project is older than this feature, add `Tables` to the exports in `src/worker.js`.

You can also use a secret with the URL and no pool. Each transaction then opens a connection of its own, with TLS, and checks the certificate. `sslmode=disable` in the URL turns this off. `ph-rs cloud deploy` checks before it calls your account that the database has a binding or a secret. It checks neither the cache nor the export. `/ready` names a binding that is missing, and the server runs without the tables.

#### Keep packages apart

**With `extensionDatabase`, a hostile package can read the tables of all other packages**, as on a native server. Each package has a schema of its own, such as `package_team_billing_1a2b3c4d`, but all of them have the same rights. Use it for packages that you trust with each other.

**With `extensionDatabases`, PostgreSQL itself keeps the packages apart.** Make a user for each package, with SQL and not in the console of a provider, because such a console often adds the user to an administrative role:

```sql
CREATE ROLE billing LOGIN PASSWORD '…' NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT 20;
GRANT CREATE ON DATABASE app TO billing;
```

At each transaction the server looks at this user. It refuses one that is a superuser, can make roles, is a member of another role, or owns the schema of another package. It also refuses the database if a schema with the name of the package belongs to somebody else, because its owner could read everything in it. The error says what to change. The server does not filter SQL, and does not look at schemas of other programs: give the user no right on them.

**A hostile package can still disturb the others of the same database.** It can make a schema with a name that another package needs, and the server then refuses that package. It can also leave long queries behind, and only `CONNECTION LIMIT` keeps them from taking all connections of PostgreSQL. Hyperdrive must not need more connections than this limit. Give a package that you do not trust at all a database of its own.

The code of a package never gets the URL, and no error or log has it. If the database does not answer, the log has the reason.

#### Transactions of a package

A separate class of the Worker, `Tables`, has the connections, so the rows do not go through the object. When a transaction ends, its connection closes, and nothing of it keeps the object awake.

- **Each statement runs in a transaction**, because the pool gives the connection to another caller after it. So `CREATE INDEX CONCURRENTLY`, `VACUUM`, `LISTEN`, cursors and other things that need a session do not work. Use `db.transaction()` and never `BEGIN` or `COMMIT` in SQL of your own.
- **A transaction has 30 seconds.** Then the server rolls it back, and the error names the limit.
- A package has at most 4 connections at once, and all packages together 16. A call waits up to 10 seconds for one. Up to 2 processors of a factory work at the same time.
- An answer has at most 8 MiB of rows.
- Values have the types of `pg`: `count(*)` is a string, a date is a `Date` in UTC, and `bytea` is a `Buffer`. An `interval` is an object without the methods of `pg`.

**A processor of a factory counts each operation once in its tables.** All its statements for one delivery are in one transaction, and the same transaction writes how far the processor is, into the table `ph_positions` in the schema of the package. If the object ends before it knows of the commit, it compares the positions after its next start, and leaves out what the tables have. Consequences for the author:

- A statement that fails does not end the others, but an error that `onOperations` throws rolls back everything of the delivery.
- Transactions in `onOperations` are parts of this one. Only one of them runs at a time. Inside of it use only its own object: a statement of `relationalDb` would wait for its end, and fails after 15 seconds. Only the first statement can choose the isolation level, and `read only` has no effect.
- If a delivery takes longer than 30 seconds, the processor gets its operations again, in smaller parts. A single operation that takes longer stops the processor, as each error does.
- Effects outside of the tables, such as a message to another service, can still happen twice. A delivery without any statement writes no position.
- While the database does not answer, the processor waits, and gets the operations later.
- After a deadlock with another transaction, or a failed serialization, the processor gets the operations again at once. If that fails too, it waits like [other work after an error](#the-alarm).

**The tables are not in a backup of the store**, and they do not move with it. [Back them up](operations.md#back-up-the-tables-of-packages) in PostgreSQL. After a restore, or after you take the object back to an earlier moment, [clear and replay](operations.md#inspect-retry-and-replay-processors) each processor with tables. Without this, the tables can have operations twice, or miss some. Only if the same object went back, and its tables have more operations than it has, does the processor stop with an error that says this. When you uninstall a package, its tables stay.

A job has tables only with `extensionDatabases`. Code in [the companion](#code-that-needs-node) has none. The option `database: "memory"` does not work here.

### Code that needs Node

An entry that the bundler marked with `"runs": "node"`, or that imports a module that an isolate does not have, can run in a companion: the program `ph-extension-host`, which starts a process of Node for each part. **Set `extensions.companion` to `true`, or the server refuses such code and starts nothing.** Every other entry stays in its isolate.

On Cloudflare the companion is a container that belongs to the class `Companion` of the Worker. `ph-rs cloud init --companion IMAGE` writes all of it. [Run code that needs Node beside a Worker](operations.md#run-code-that-needs-node-beside-a-worker) has the commands, also for a project that you have already and for a companion on your own computer.

- **Only a call opens the connection.** Ten seconds after the last one the processes end, and then the connection. A start of the server, a look at `/ready` and an alarm without work for the package do not open it. An edit opens it if a package there has processors, because only its code knows which documents they want. So does a start with other code of the package, or while a processor still has something to get, such as a deletion that failed. The next call begins with new variables, so keep data in documents. A listener of `subscribeToSource` also ends with its process.
- **If the companion ends during a call**, a query gets an error, and the next one works. A step of a workflow is [`INDETERMINATE`](operations.md#settle-a-step-whose-outcome-is-unknown), because it can have done its work.
- **The container runs only when it is needed.** The first call starts it. It ends five minutes after the last connection, and your account pays for this time. Each start makes a new token, which only the class and the container have. The server reaches the container through its class, and the container has no address on the internet.
- The companion has nothing of the server: no key and no secret. It gets the state of a document only if an edit or a replay needs [a model for Node](#models-that-need-node), and keeps nothing of it. It gets the files of a package by their digest and checks them, the variables of the package when its process starts, and the connection of a piece only with its call.
- The rights of a call, the eight places of the other code, the limits of time and the 8 MiB for one message are the ones of an isolate. `extensionLimits.workerMemoryMb` and `workflowLimits.workerMemoryMb` count here.
- **`extensionNetwork` is weaker here than in an isolate.** It stops the usual requests of Node, and the code can go around it, as on a [native server](operations.md#limit-the-network-of-a-package). Pieces also cannot reach private addresses in the usual way.
- The code of all packages runs as one user of the companion, as on a native server. Install only packages that you trust.

If the setting is on and the deployment has no companion, `/ready` says so.

### Models that need Node

With `extensions.companion`, a package can have models that use modules of Node. The companion runs their reducers, their checks of inputs and their upgrades. The object still decides everything else: it checks the size of each answer, computes the hashes and stores the operations. The model cases of the contracts give the same hashes there as in QuickJS and on a native server. **A model that runs in QuickJS never goes to the companion**, also if the setting is `"always"`.

- **One job needs few messages.** The object sends the actions of a job together, with the state of the document once. So 400 edits in one mutation are as many messages as one edit. Many mutations with one edit each need one message or more for each, so send edits together.
- **Only work that needs the model opens the connection.** The server keeps the definitions of the models from the installation, so a start opens none. A read opens none while the stored state of the document is good. An old revision, or a document whose stored state is lost, needs the model.
- **While the companion does not answer, edits wait and do not fail.** The server tries again after a second, and then after pauses that grow up to a minute. The edit is in the database, so it also waits over an end of the object. Edits of documents with other models go on. A request that needs the model for its own answer, for example a query for an old revision, gets the error `SERVER_BUSY`, and the client can send it again.
- **A reducer that throws an error gives an operation with this error**, as everywhere. If a new process ends at an action, or needs too long for it, the package is the reason. Then the edit fails like one on a native server, after the repeats of `node.limits.maxRetries`.
- **Documents of one model are edited beside each other**, each in its own process. Up to four documents wait for the companion at once, also of different models. `node.modelLimits.callSeconds` counts for each action, and the default is the 10 seconds of a model in Node.
- The other limits of a document stay: 4 MiB for its state, and 2,048 actions for one job.
- If the companion is away while the server meets a package for the first time, `installPackage` fails with `SERVER_BUSY`. A package that comes with the deployment is set aside until the companion answers, and the server tries it again by itself.

### Host plugins

With a companion, the server also runs the [lifecycle plugins](packages.md#mount-a-lifecycle-plugin) of the packages that come with the deployment, which are the `packages()` of your own class. `hostPlugins` selects them as on a native server. A plugin of a package that you installed later does not run.

**The server asks each plugin only once.** It runs all hooks of a start, and stores the options and the names of the routes and graphs that the plugin has chosen. Then it starts again with these. It asks again after a change of the settings, of the variables of the plugin, of the packages or of the version of the server. Until it has the answers, `/ready` names the plugins, and the server works without them. If a plugin fails, `/ready` says so, the reason is in the log, and the server tries again with pauses that grow.

- **The process of a plugin runs only while something calls it.** Each new process first runs all hooks of a start, in the same order, and only then the call. So a hook can run many times, and must register the same routes and graphs each time. If they differ, the call fails, and the next start of the server asks the plugin again.
- `onShutdown` runs before such a process ends: when nobody used it for some seconds, and when the container stops. It has five seconds. It does not run if the platform ends the object or the container without a warning.
- **A plugin that works without a call**, for example with a timer, needs `"companion": "always"`. The processes of the plugins and the container then never sleep, and the server starts them again within 30 seconds if they end. The object also stays awake. Your account pays for all this time.
- A plugin cannot add a drive. Declare it in `node.drives`.
- A graph or a route that is there already does not stop the server. The later plugin is left out, and `/ready` names it.

### Start of a package

The object never waits for the code of a package. When it meets code for the first time, it starts it right after its own start, and `/ready` names it until then. Requests to this code get the answer of a server without the package. The database keeps what the code offers, so after a restart it starts only with its first call. A subgraph must therefore describe itself in the same way each time.

A package that cannot start does not stop the server or other packages. **`/ready` names what is missing and still answers 200**, and the log has the reason:

- A subgraph that fails is left out, and the rest of its package runs. If a processor, a job or a piece fails, all code of the package is set aside.
- **The order in which packages start does not change the schema.** A subgraph can name a scalar of a package that starts later, or that you install later. `/ready` names it as left out until then. If two packages [conflict](operations.md#packages-that-fail-at-startup), the one whose name comes first in the alphabet is served, even if the other one started before it. A package comes after those whose models it requires, and the ones that an administrator installed come last.
- A start may take 20 seconds.
- The database keeps the failure, and the server does not try the code again before a pause is over. This is 5 seconds after the first failure, and it doubles up to half an hour. The next try then comes with the alarm. For a subgraph it comes with a later start of the object. Other files of the package are tried at once.
- The documents of a package that cannot be read or checked are read-only, as after an uninstall. [The server tries it again](#install-a-package) by itself.
- [`strictExtensions`](operations.md#packages-that-fail-at-startup) stops the start of the server for the failures that it knows then. It has no effect on code that starts later.

### The network of a package

- **A package reaches only public hosts.** A gateway checks each request with the rules that the server has for its own requests, and each redirect again. It refuses private and special addresses and names such as `localhost` or `database.internal`. Raw sockets do not work.
- **[`extensionNetwork`](operations.md#limit-the-network-of-a-package) limits a package to the hosts that you list.** The list cannot permit a private address.
- The log has a line for each request, with the package, the method, the host and the status. It leaves out the path, because this can contain a secret.
- The platform does not show the address of a name. So the gateway cannot refuse a public name that leads to a private address.
- Code cannot reach the database of the object, the signing key, the bindings of the Worker or the code of another package.

### Limits of package code

- `extensionLimits.callSeconds` and `processorSeconds` end a call, as on a native server, with its timers and requests. The platform also stops code that computes for this long without a pause, or for 10 seconds if the limit is higher. **`workerd` on your own computer does not do this**, so there an endless loop holds up the whole server.
- `extensionLimits.workerMemoryMb` has no effect. An isolate has 128 MB.
- One message between the server and the code has at most 8 MiB, also if `extensionLimits.maxMessageBytes` is higher.
- **Eight parts can work at the same time**, because the platform permits only a few calls at once. The others wait up to 30 seconds for their turn. Only four parts can have open subscriptions. All calls and subscriptions of one part use one place.
- A processor or a job starts when its work is due, in the time of [the alarm](#the-alarm). A job keeps its next time in the database, so a restart does not run it again.
- [A subscription of a package](#subscriptions-while-the-object-sleeps) cannot begin again. It ends with an error if its isolate or the object ends, and the client has to subscribe again.

## Back up and move a store

`ph-rs backup` and `ph-rs restore` copy the whole store of a server that runs, over the network. The same archive goes into a Worker and into a [native server](operations.md#backup-and-recovery-drill), and the documents keep their history, signatures and permissions. Only an account in `ADMINS` or `authorization.admins` can do this. `ph-rs access-token` prints a token of your account.

```sh
export TOKEN=$(ph-rs access-token --expiry 1h)
ph-rs backup ./store.jsonl.gz --url https://documents.example.org --token-env TOKEN
```

**Treat the file like a password.** It has the documents, the permissions, the sessions and the accepted credentials of the server, and its secrets in encrypted form. Only your user can read it. The two keys, `PH_RENOWN_PRIVATE_KEY` and `PH_WORKFLOWS_SECRETS_MASTER_KEY`, are not in it. Save them apart. Without the second one, nobody can decrypt the secrets.

- The server goes on meanwhile. An edit is complete in the archive or not in it. Only one archive is read at a time, and it ends early if the client reads nothing for a minute.
- If somebody erases a document meanwhile, the archive can end early, and the command tells you to run it again. An archive never has a document whose erasure was done before its end.
- The platform permits 5 minutes of computing for one request. On a laptop, 40,000 operations with 49 MB took 2 seconds. For a store of several gigabytes, use `cf durable-objects export` instead, which writes the database as one file. `restore` reads that file too.
- **The archive has the operations that [moved into the bucket](#old-operations)**, in their place in the history. The file of `cf durable-objects export` does not have them. So `restore` refuses such a file if any operation has moved, and says so.
- The platform permits 10,000 calls of the bucket for one request. A backup of more than about 300,000 operations from the bucket can need more, and then it ends early. Set a higher number in `wrangler.jsonc`, for example `"limits": { "subrequests": 1000000 }`. This needs a paid plan of the platform.

**To change a server that people use to another host, take [`ph-rs cloud move`](operations.md#move-a-server-to-a-worker-or-back).** It makes and restores the archive for you, and takes care that the two servers never both accept edits. The commands here are for a copy, and for a server that nobody uses.

### Restore into a Worker

1. Deploy the Worker with the same models, and with a new [`PH_SWITCHBOARD_NAME`](#settings-and-secrets) if the old one has data. Nobody may use it yet, and you install [packages](#install-a-package) only after the restore. **The server never replaces a store with data.**
2. Set `PH_WORKFLOWS_SECRETS_MASTER_KEY` to the key of the old server. To keep its identity, set `PH_RENOWN_PRIVATE_KEY` too, and stop the old server for good. Two servers must never write with one key. With another key, the account of the old server is left out, because it signs in only the old key.
3. Run the command. The input can be anything that [`restore`](operations.md#backup-and-recovery-drill) reads, also the folder of a native backup.

```sh
ph-rs restore ./store.jsonl.gz --url https://new.example.org --token-env TOKEN
```

The command first checks the whole archive on your computer. Then it sends it in parts, because the platform refuses a request above 100 MB. The command ends when the server answers `/ready`.

**Until the archive is complete, the server does nothing else.** It runs no job, talks to no peer, and answers everything except `/health` with status 503 and `RESTORE_NOT_COMPLETE`. If the command stops, run it again. It goes on where it was, or begins again if you give it another archive. This waiting does not end by itself: to use an empty server instead, choose another `PH_SWITCHBOARD_NAME`.

**The whole history goes into the database first**, and old operations move into the bucket only later. So a store that needs more than 10 GB without the bucket cannot go into a Worker. It can go into a native server.

The command does not replay the history, as a restore into a native server does. To check an archive like this first, restore it into an empty data directory with `ph-rs restore --data-dir`.

### The attachments of a moved store

The files of the attachments are not in the archive. Both commands say how many there are, and print the folder of the server in the bucket, `files/<id of the object>/`. Copy them with a tool for R2, such as `rclone`:

| From | To | Copy |
| --- | --- | --- |
| A Worker | A native server | Everything in `files/<id>/` into a folder `attachments` beside `store.jsonl.gz`. Then run `ph-rs restore` with the folder that has both. It checks each file and gives it the name of its content. The file of `cf durable-objects export` works too, as `store.sqlite3` in that folder |
| A native server | A Worker | The contents of the folder `attachments` of the backup, which are in `content/`, into `files/<id>/` |
| A native server with S3 | A Worker or a native server | The same, from the bucket: everything below its prefix. The names there have the form `ab/cd/abcdef...` |
| A Worker | Another Worker | Everything in `files/<old id>/` into `files/<new id>/` |

The server works without them, and only their downloads fail until you have copied them, or until somebody uploads the same file again.

**The files of [installed packages](#install-a-package) are not in the archive either.** They are in `packages/<id>/` in the bucket. For another Worker, copy them into its folder `packages/<id>/`, or install the packages again after the restore. Until its files are there, a package does not start, and its documents can only be read. The server looks for them again by itself, with pauses that grow. A native server takes packages from its own [settings](packages.md).

## What does not work yet

- Uploads above the [limit of the platform](#attachments) for one request. A native server with S3 gives the client a signed address of the bucket for that.
- The installation of a package by the server itself, directly from a registry. [`ph-rs install --url`](#install-a-package) does it from your computer.
- [Tables](#tables-of-packages) for code of packages that runs in [a companion](#code-that-needs-node).
- Some parts of a server with [several objects](#several-objects), which the list there names.
- Other commands of `ph-rs` that open a data directory. `doctor`, `compact`, `rebuild` and `processors` work with [`--url`](operations.md#maintain-a-running-server). For the others, [move the server to your computer](operations.md#move-a-server-to-a-worker-or-back).

## Size and speed

`npm run build:worker` writes `worker.js`, `ph_worker.wasm` and `quickjs.wasm` into `target/worker`, and the static files into its folder `assets`. It prints the versions of its tools and the sizes. **The platform accepts a Worker of up to 10 MB with gzip**, and this one has 7.5 MB.

The [profile `worker`](../Cargo.toml) compiles for the smallest size (`opt-level = "z"`). The two engines of models, SHA-256 and the arithmetic of P-256 keep another level, because they need most of the processor time. That saves about 0.9 MB, and an edit, a start and a model of a package take less than 5% longer. The build does not use `wasm-opt`: with `-Oz`, the program is 12% smaller, but not with gzip, and the build takes 12 minutes longer.

The build fails if the size with gzip is more than 10% above the one in [numbers.json](../crates/ph-worker/numbers.json). The test of the edits fails if the rows of an edit are more than 20% above that file. If a change needs more, write the new numbers into the file in the same pull request, and say why.

| Part | Size | With gzip |
| --- | --- | --- |
| The program | 20.1 MB | 7.0 MB |
| The engine of JavaScript | 1.4 MB | 0.5 MB |
| `worker.js` | 0.15 MB | 0.05 MB |

The scripts of the explorer are 0.7 MB with gzip. They are static files, so they do not count for the size of the Worker.

This build takes several minutes, because it makes the program small. With `--examples` it is faster and larger, only for tests.

These numbers are from 2026-12-26 on a Mac with an Apple processor and `workerd` 1.20261223.1. **A real account will show other numbers**, because its storage and its processors differ.

| What | Result |
| --- | --- |
| First request after a start | 150 ms at the very first start and after an update. Then 115 ms, and 130 ms with 20,000 protected documents |
| Signed edit | 2.5 ms for half of them, 3.5 ms for 95% |
| Query of one document | 0.6 ms and 0.8 ms |
| Memory of the program | 17 MB after the very first start, 17.5 MB after 1,000 edits. After a later start 9 MB, and 15.4 MB with 20,000 protected documents |
| Rows of the database for one edit, with the work after it | 16 written and 41 read, and 2 changes of the alarm. If the client gets the ID of the job and does not wait for its end, 24 and 48 |
| Rows of the database for one open subscription | None, or 1 when it opens and 1 when it ends if it is larger than 16 KB |
| Upload and download of 90 MB | The memory of the program grows by 0.1 MB |
| Rows of the database for one file | Reservation: 8 written and 8 read. Upload: 14 and 20. Download: 2 and 16 |
| Sleep after the last event | Between 9 and 10 seconds later |
| Growth of the database | About 3 KB for each edit |
| A push of 47 MB with 50,000 signed edits of a TypeScript peer | The answer comes after 51 s, and all edits are there after 191 s. The program has 32 MB of memory. For each edit the database writes 4 rows and reads 8 |
| Highest memory of the program for one edit | A text of 3.9 MB: 78 MB. 150,000 small numbers: 71 MB. 14,000 small objects: 75 MB. 2,000 actions: 57 MB |
| A [restore](#back-up-and-move-a-store) and a backup of 40,000 operations, 49 MB | 3 s and 2 s on a Linux laptop. The program has 13 MB of memory after each |
| Highest memory for ten edits of 3.9 MB at once | 75 to 82 MB. One or two get their answer, and the others 503 |
| Highest memory of the program for answers | A document of 4 MB: 29 MB over HTTP, 40 MB as an event stream, 36 MB over a WebSocket, 79 MB after an edit that asks for all of it. Eight aliases for a document of 3 MB: 56 MB. Ten such queries at once: 64 MB. 1,000 operations with 400 small fields each: 48 MB. A backup beside twelve large queries: 72 MB |
| Highest memory for lists and a sync channel with 24 MB | 32 MB. A page of small documents reads as many rows as without the limit. The first poll of a new sync client reads up to twice as many, 11,000 for a drive with 300 documents |

Measure them again with `node crates/ph-worker/tests/edit.mjs 1000`, `node crates/ph-worker/tests/large.mjs`, `node crates/ph-worker/tests/memory.mjs` and `node crates/ph-worker/tests/push.mjs 50000 960`. The nightly workflow has the size, the times and the rows in the summary of each run.

Models of packages need more time. These numbers are from a Linux laptop, with `node crates/ph-worker/tests/models.mjs`:

| What | Rust | JavaScript |
| --- | --- | --- |
| 1,000 small edits of a small document, 100 in one request | 1.2 s | 1.2 s |
| 1,000 edits that each add an entry to one list, 100 in one request | 4.2 s | 10 s |

The second row grows with the document, because the server hashes the whole state after each edit, and the reducer of this example reads the whole list.

## Test it

`npm run verify -- worker` builds the Worker and runs its tests in `workerd`. It needs no account.

What a client can see is the same on each host, so one list has the tests for it: [switchboards](../interop/switchboards). They use only HTTP and WebSocket: queries, mutations, errors, permissions, both protocols for subscriptions, sync, files, packages, webhooks, workflow pieces, a sign-in with OAuth, the MCP tools, analytics, an erasure, the AI gateway, and an end without a warning. One of them compares the text of all GraphQL schemas with those of a native server. Run the list, or the tests with a part of a name:

```sh
node interop/switchboards.mjs --kind worker
node interop/switchboards.mjs --kind worker --objects 2
node interop/switchboards.mjs --kind native sockets
node interop/switchboards.mjs --kind fleet
node interop/switchboards.mjs --kind serve
PH_TOKEN=<token of an administrator> node interop/switchboards.mjs --kind url --url https://<your server>
```

The last command writes documents into the server, and leaves out the tests that need a server of their own or a second account. The kind `fleet` is for [several servers with one store](qualification.md#several-servers). A test can run for only one host, or leave one out, if it names the difference: a setting without a meaning in a Worker, a row of [Differences from TypeScript](differences.md), a point of [What does not work yet](#what-does-not-work-yet), or what [several servers refuse](operations.md#several-servers-with-one-store). Without that the run fails.

Two more scripts with [TypeScript peers](interop.md#typescript-peers-and-the-hosts-of-a-server) and the one with the Connect UI in a browser run a native server and a Worker beside each other. They are in the profiles `interop` and `browser`, which run each night.

The other tests look inside the object:

- [edit.mjs](../crates/ph-worker/tests/edit.mjs) creates, edits and reads a document, also after a restart.
- [models.mjs](../crates/ph-worker/tests/models.mjs) runs the [model cases](../contracts/models) with models in Rust, WebAssembly and JavaScript and compares their hashes. It also has reducers that never end or fill the memory.
- [crash.mjs](../crates/ph-worker/tests/crash.mjs) kills the process 20 times while edits arrive, and 200 times each night. No accepted edit is lost, and none is there twice.
- [alarm.mjs](../crates/ph-worker/tests/alarm.mjs) sends no request and waits for the alarm: after 10 kills in the middle of its work, for a workflow with a pause and other work that is due later, beside work that always fails, and after requests whose body is slow. It also lets one Worker follow another one that is away at first, with a quiet time and many edits.
- [workflows.mjs](../crates/ph-worker/tests/workflows.mjs) runs a schedule without a request, a run with a delay over five kills, the page of an approval after a sleep, and requests that wait for their run. Some of these tests run with a faster clock.
- [pieces.mjs](../crates/ph-worker/tests/pieces.mjs) runs a trigger that polls over a sleep and kills, and ends the object during calls with an effect outside. [Another script](../interop/pieces.mjs) runs [published pieces](packages.md#pieces-in-a-worker). It needs the network, so CI does not run it.
- [archive.mjs](../crates/ph-worker/tests/archive.mjs) moves a store from a native server into an object and back, and compares every line. Kills, lost answers and wrong archives come in between.
- [move.mjs](../crates/ph-worker/tests/move.mjs) runs `ph-rs cloud move` from a native server into an object and back, while people edit, a workflow waits and a TypeScript peer is connected. It ends the command at each of its requests, gives a move up, and moves a store of the TypeScript server. Give it the number of documents, such as 2000.
- [large.mjs](../crates/ph-worker/tests/large.mjs) starts an object with 20,000 protected documents. The first query must be there within a second, with less than 40 MB of memory.
- [push.mjs](../crates/ph-worker/tests/push.mjs) sends a large push from a TypeScript peer, ends the object in the middle of it and after its answer, and sends ten large pushes at once. It also counts how often a TypeScript peer negotiates while the object starts three times. Give it the number of edits and the size of each one for more than its 3 MB.
- [memory.mjs](../crates/ph-worker/tests/memory.mjs) sends the largest edits that are allowed, larger ones, and many at once. The program must stay below 90 MB. For the many at once, the middle of five objects counts. Then it reads eight large documents in one query, ten such queries at once, many small fields and names of the schema, the largest document over each protocol, and lists and a sync channel with 24 MB. It also checks that a full object starts again, but not under an open WebSocket or an answer that a client reads slowly.
- [loop.mjs](../crates/ph-worker/tests/loop.mjs) has a job and background work that end the program each time that they run.
- [telemetry.mjs](../crates/ph-worker/tests/telemetry.mjs) reads each line of the log, compares the counters after a sleep and an end, and sends metrics, traces and one report about a panic to a server on the same computer. The object still sleeps.
- [purge.mjs](../crates/ph-worker/tests/purge.mjs) erases a document with 20,000 operations, and kills the process three times in the middle of a page. Nobody sees the document in between.
- [objects.mjs](../crates/ph-worker/tests/objects.mjs) runs [two objects](#several-objects) behind one address: requests with and without a drive, a search while somebody creates documents, a removed member while either one ends, files, and packages. At the end it counts that neither object writes anything without a request.
- [moves.mjs](../crates/ph-worker/tests/moves.mjs) moves a drive to the other object and back while two clients write. The old object ends in the first move, and the new one in the second. Each accepted write must be there once. With `--large`, it has 500 documents and four clients.
- [versions.mjs](../crates/ph-worker/tests/versions.mjs) puts the Worker in front of the version before in front of the new object, with edits, an event stream and a file. It also starts the object with an order to take its store back.
- [maintenance.mjs](../crates/ph-worker/tests/maintenance.mjs) checks and rebuilds 400 documents, or as many as you name. It kills the process three times during the rebuild and edits documents meanwhile.
- [segments.mjs](../crates/ph-worker/tests/segments.mjs) moves [old operations](#old-operations) into the bucket and kills the process during a move and during an erasure. A new peer and a backup must get every operation with the same hash.
- [keys.mjs](../crates/ph-worker/tests/keys.mjs) changes the signing key and the key of the vault while the server runs, with a kill in between.
- [host.mjs](../crates/ph-worker/tests/host.mjs) checks two objects in one isolate, errors that end the object, headers that a caller invents, the settings of a native server, a start without a key or an administrator, the page that this gives, streams, and peers that never answer.
- [files.mjs](../crates/ph-worker/tests/files.mjs) uploads and downloads 90 MB, sends wrong files and invented orders, ends uploads and the object in the middle, and copies the files of a drive from and to a native server.
- [sockets.mjs](../crates/ph-worker/tests/sockets.mjs) lets the object sleep under 50 WebSockets with both protocols and under event streams, also with the clients of `graphql-ws` and `graphql-sse`. It revokes a credential meanwhile, lets a token end, and checks that a mutation runs once. It also has clients that do not read, streams that the client closed, and errors that end the program.
- [packages.mjs](../crates/ph-worker/tests/packages.mjs) runs the code of 12 packages at once, and packages that cannot start. It checks what a package can reach, with and without `extensionNetwork`, a call that never ends, jobs and processors after a restart, and subscriptions that keep the object awake.
- [companion.mjs](../crates/ph-worker/tests/companion.mjs) runs code that needs Node in a companion on the same computer. It kills the companion during a query and during a step, ends the object during a step, and counts the connections: none without the setting, and none without work. It also starts the class of the container with a program in place of the container, and runs a host plugin over a restart, a pause and a stop.
- [node-models.mjs](../crates/ph-worker/tests/node-models.mjs) runs the model cases in a companion and compares the hashes with QuickJS and a native server. It counts the messages for 400 edits, and ends the companion and the object in the middle of a job. With `--measure` it tells the time and the memory for a state of 3 MB.
- [container.mjs](../crates/ph-worker/tests/container.mjs) runs code that needs Node in a real container, kills it during a call, and lets it sleep. It needs Docker on Linux, and the internet for one image.
- [uploads.mjs](../crates/ph-worker/tests/uploads.mjs) uploads, installs and removes a package. It ends the server in the middle of the upload and before the installation, and sends wrong archives.
- [site.mjs](../crates/ph-worker/tests/site.mjs) asks a native server and a Worker with the same Connect site for the same paths and compares the answers. It counts the starts of the object, and gives it sites that do not fit. The [browser test](../crates/ph-connect/tests/site.mjs) runs Connect from a Worker with `--worker`.
- [serve.mjs](../crates/ph-worker/tests/serve.mjs) runs [`ph-rs cloud serve`](#run-it-on-a-private-server): two starts with one folder, a `workerd` that ends, both ways to stop, a companion, and the address that a proxy gives. The kind `serve` above and `--serve` for `crash.mjs` and `move.mjs` run these tests against the same command.
- [cloud.mjs](../crates/ph-worker/tests/cloud.mjs) packs the Worker, and runs `ph-rs cloud init`, `dev` and `deploy --dry-run` and the template with the real `wrangler`. This one needs the npm registry.

The [tests of ph-extensions](../crates/ph-extensions/tests) run the same packages in processes of Node, in isolates of `workerd` and in the companion. They need no build of the Worker.
