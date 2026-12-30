# Threat model

This page says who can reach the parts of this port, what each of them can do, which check stops them, and what nothing protects. Read it before you give a server, a site or an app to other people.

**No outside person has reviewed the security of this code.** The maintainers read the listed crates as an attacker and tested the checks. That is not an audit, and this is an experimental port. [Report a weakness](../SECURITY.md) in private.

This page describes the code of the same version. Where it names a setting, [Settings](settings.md) has the variable and the default.

## What to protect

| What | Where it is | Who can use it if it leaks |
| --- | --- | --- |
| Documents and their history | The store of each peer, not encrypted by Powerhouse | Everybody who can read the file or the database |
| Files of documents | The attachment folder or the S3 bucket, not encrypted by Powerhouse | The same |
| Signing key of a server or a device | A file that only its user can open. In a browser, sealed in the storage of the site | They sign as this device, and act as the account while its credential is valid |
| Bearer tokens | In memory, and in the requests of clients | They act as the user until the token ends, at most `authorization.maxTokenSeconds` |
| Credentials of workflows and of the AI gateway | The store, encrypted with the secrets key | They use the other service as you |
| Secrets key | `secrets.key` in the data folder, or `PH_WORKFLOWS_SECRETS_MASTER_KEY` | They decrypt the row above in a copy of the store |

If one of these leaks, [replace the key](operations.md#replace-a-leaked-key).

## Who can reach what

| Part | Reachable by default | What changes this |
| --- | --- | --- |
| Switchboard | Programs and browsers on the same computer. It listens on `127.0.0.1` | `server.host`. A network address with the policy `OPEN` stops the start, unless `server.allowPublicOpen` accepts it |
| Browser site | Everybody who can load the page. The site itself has no secrets | The web server in front of it |
| Desktop app | Programs of the same computer can reach the local HTTP port of `ph-window` and of the Tauri app. `ph-desktop` opens no port. Other computers reach none of them | Nothing. The port is always on `127.0.0.1` |
| Router (`ph-router`) | Nobody. It is a library in your program and does not listen | Your program |
| `/metrics` on a listener of its own | Off | `server.metricsAddress`. An address that is not loopback needs the token |

**Every server speaks plain HTTP.** Use a proxy with TLS in front of a server that other computers reach. The [deployment guide](deployment.md#serve-https) has one. Without it, everybody on the path can read tokens and documents.

## The policies

`authorization.policy` decides what a caller needs. **The default is `OPEN`, which checks nobody.**

| Policy | A caller without a token | A caller with a token |
| --- | --- | --- |
| `OPEN` | Reads, changes and deletes every document. Only the tools for operators are off, such as the installation of packages, erasure, the AI gateway and workflows. `ai.allowWithoutAuth` opens the AI gateway to everybody on a server with a loopback address | The same |
| `ADMIN_ONLY` | Reads no document and changes nothing | The same, unless the address is in `authorization.admins`. With `authorization.ownerClaim`, the first account that signs in on a loopback address becomes the administrator |
| `DOCUMENT_PERMISSIONS` | Uses only documents that are open to everybody | Also uses the documents that a grant or the ownership gives |

[What anonymous callers can read](operations.md#what-anonymous-callers-can-read) lists what stays public with each policy. `authorization.requireAuthenticatedCaller` closes that too.

`authorization.protectedByDefault` is on. If you turn it off, **everybody can also change** a document without a protection of its own, and not only read it.

## What each party can do

### An anonymous caller

| Attempt | Check |
| --- | --- |
| Read or change a document | The policy, for each document. A document that the caller cannot read looks like a missing one |
| Use the server from a hostile web page | `server.origins` is empty, so other origins are refused. Cookies are never used. GraphQL takes a change only from a `POST` with a JSON body, which a browser does not send to another origin without permission |
| Point a hostile host name at a local server | The [host check](operations.md#addresses-browsers-and-proxies), on loopback addresses and on `OPEN` servers |
| Use up the server | [Request limits](operations.md#request-limits) for the body, the memory of its values, the query cost, running queries and MCP calls, the steps of an MCP filter, connections, and the time to read an answer. With `authorization.requireAuthenticatedCaller`, the token is checked before the body is read |
| Give work to all [objects of a Worker](worker.md#several-objects) with invented names | The limits of a query, and the number of running requests of its caller, come before the search for its documents. One request can name 1,000. A subscription takes one of these places for its search. The Worker in front has at most 100 open questions about unknown drives, and 25 from one IP address |
| Find out whether a document exists, on a server with several objects | A document that the caller may not read gets the answer of a missing one. There are two exceptions: while its drive [moves](worker.md#move-a-drive), and for a drive in the `Drive-Id` header, where only a missing one gets `wrong-shard`. This protects the answer, and not the time that it takes |

Not protected:

- **Nothing limits the requests or the connections of one address.** One client can take all places for event streams. Limit both in the proxy.
- A caller can make new keys at no cost. Each new pair of key and account causes one question to the Renown service, so limit the rate in the proxy for this reason as well.
- A request with a `Drive-Id` header shows whether the server holds that drive.
- Anonymous sync channels have no owner. The first user who signs in and uses the ID of the channel gets it. Nothing limits the number of channels.

### A signed-in user

A token is a statement that the app key of the user signed. The server checks the signature, the times and the audience, and then asks Renown whether the account still trusts the key.

| Attempt | Check |
| --- | --- |
| Act as another account | The signature of the token, and the credential that the wallet of the account signed |
| Continue after a revocation | The server asks Renown again after `node.renown.cacheTtlMs`, 60 seconds by default. A revocation also closes open WebSockets |
| Read or change a document of somebody else | The grants of the document, for queries, subscriptions, sync, search, MCP and attachments |
| Change grants | Only an account that may manage the document. A document has at most [1,000 grants](operations.md#request-limits) of each kind |
| Read a file by its hash | A readable document must use the file |
| Fill the attachment store | `attachments.maxBytes`, `attachments.maxOpenReservations`. **The byte limits for each account and for the server are off by default**. On an `OPEN` server everybody can store files, and all callers without an account share the limits of one |

Not protected:

- **A token without an audience also works at every other server that trusts the account.** This is the default, because the TypeScript clients name none. Set `authorization.audience` when your clients can send one.
- Whoever knows the hash of a stored file and can write a document can name the file there and then read it. Do not treat the hash of a private file as public. TypeScript does the same.
- With `authorization.offlineCredentials`, a revocation has no effect while Renown does not answer.
- A user with read access can keep a copy. A later change of the grants does not reach it.

### A peer

A peer is another server or client that sends operations.

| Attempt | Check |
| --- | --- |
| Send operations with a changed content, author or document | The signature of each action. A server always checks it. No setting turns it off |
| Write without permission | The right of the caller of the push, and the grants in the document at the place of the operation in the history |
| Write as an account without its consent | With `node.requireCredentials`, each signer needs a credential of the account. **This is off by default.** The signature then proves the key, and the account is only what the signer says |
| Read a document that the filter leaves out | The server applies the permissions of the caller to each page |
| Erase a document at your server | Only a purge from a key in `authorization.purgeAuthorities`. The list is empty |
| Erase a document in the browser or the desktop app of a person | A server that the person connects to can do it for the documents that are or were in the drive that it shares. The app does not ask. `ph-rs sync` with the settings of a server takes only the keys in `authorization.purgeAuthorities` |
| Send very much at once | `server.limits.maxPushOperations`, and `node.limits` for each job. With 10,000 documents that [wait for a repair](operations.md#repair-one-document-of-a-channel), a channel takes no more |
| Make the server load code | No name or address in a document or an operation loads a package |

Not protected:

- **A peer that you connect gets everything that its account may read**, and nobody can take it back.
- A peer can move its own edits to an earlier place in the history, up to the [limit for late edits](interop.md#how-late-an-edit-may-be).
- `allowInsecureHttp` for a peer sends its token without encryption.
- While a drive or folder is damaged, a push gets status 503 for an ID below it, and another answer for an unknown ID. So a peer that knows an ID can learn that the document exists.
- A credential that ended or was revoked can still prove an earlier edit. The check of the live caller is separate.

**The documents of a connection are those of the store, not only those of the drive.** This is the rule for the side that connects, such as an app or a server with a remote. TypeScript has the same one, and a document that moves from one drive to another needs it:

- **The server can write** to each document of the store whose ID it has, inside or outside of the shared drive. The signature of each operation and the grants in the document decide, as for every peer. A document without grants takes the operation.
- **The server can read** what belongs to the shared drive. A document belongs to it from the moment when the drive has a link to it, whoever added the link. The app then sends the document with its history, also if it was in the store before.

The other side checks more: a server compares each document with the permissions of the caller, unless its policy is `OPEN`. So connect only servers that may have all documents of a store. For the others use a store of its own for each circle of people, such as another `--data-dir` of `ph-rs`, another user data folder of the desktop app, or another browser profile for Connect.

### A package

**A package can do everything that the system user of the server can do.** Its process can read the keys, the store and the network. The process limits in [`extensionLimits`](operations.md#limit-the-code-of-packages) protect the server from mistakes and not from an author with bad intentions.

| Attempt | Check |
| --- | --- |
| Arrive without the operator | A server starts only packages that the settings or `ph-rs package add` approved. `installPackage` needs an administrator and works only for approved packages |
| Change after the approval | The manifest has a digest for each file, and the host checks them before each start |
| Write outside its folder during the install | The archive reader refuses links, absolute paths, `..` and files over its limits. No install script runs |
| Come from a changed registry | The lock has the SHA-2 digest of the archive. It does not help if the registry was hostile when you made the lock |
| Act as another user in a request | The host decides with the caller of the request. The package cannot name another one |

A processor reads every document, whatever the policy is. A subgraph decides itself what it returns. Give each server a system user or a container of its own. See [trust the packages that you install](packages.md#trust-the-packages-that-you-install).

### An editor

| Where the editor runs | What it can do |
| --- | --- |
| React editor in the native desktop app, `ph-desktop` | It gets one document in a separate web view without network. It reads and changes only this document. It reads the other documents of the drive only if its manifest has `readDrive`, and files only with `attachments`. It cannot change permissions or delete |
| Editor in a Connect site, also in a desktop window and in the Tauri app | **Everything that the page can do.** It runs in the page and can use the account of the user, every document of the browser store and the network |
| Native Rust editor | Everything that the app can do. It is part of the program |

The [Content-Security-Policy](connect.md#limit-what-the-pages-can-load) of a site stops scripts from other addresses. It does not limit an editor of the site, because `connect-src` has no limit by default.

### A workflow piece

A piece is package code, so the section about packages applies. Its process gets only the secrets of the connection that its step names. The host also gives it these limits, which **hostile code can go around**:

| Attempt | Check |
| --- | --- |
| Use a connection of another workflow | The vault gives a secret only to the connection or the workflow that owns it |
| Reach a private address | The network rules of the pieces. `workflowLimits.allowAddresses` opens addresses |
| Change a document | A step has the rights of the workflow, and not those of the person who started it |
| Show a secret in the history | The history has a copy [without the known secrets](operations.md#secrets-in-workflows). A token that a step copies into another field can still show |

**A person with `WRITE` for a workflow can use its connections and its rights**, also for documents that this person cannot change directly. Give this access only to people whom you trust with both.

A connection document can use an app of `workflowOauth.apps`. The secret of the app goes only to the hosts in `tokenHosts`.

A sign-in with OAuth2 stores a token only after a click on a page that names the connection and the account that started the sign-in. The page cannot check who reads it. **Somebody who continues the sign-in of another person gives that person's connection the use of their own account.** The name of the connection comes from the people who can change it, so look at the address of the account.

### An address that a server calls

A server sends requests to addresses that a document, a peer or a setting names: other Switchboards and their files, the Renown service, the model gateway, the licence service and the token address of an OAuth provider. The libraries for S3, for OpenTelemetry and for error reports send their own requests, only to the address that the operator set.

| Attempt | Check |
| --- | --- |
| Send the server, with its token, to another address | No redirect is followed |
| Keep a request open, or fill the memory with an answer | A limit for the time, and a limit for the size of each answer that the server keeps in memory. A file and an answer of the model gateway go on in blocks, and have a limit for the time without a block |
| Name a bucket for a file at a private address | A peer accepts it only from a server in a private network or on the same computer, see [the rules](operations.md#direct-s3-uploads). Otherwise the file goes through the server |
| Use the token address of a connection to reach a private address | The server connects only to an address that it checked, so a name cannot change between the check and the connection. `workflowLimits.allowAddresses` opens addresses. An address that the operator set is not limited |

**Code that runs in WebAssembly, in a browser or on Cloudflare Workers, does not see the address behind a name.** There the check refuses private addresses in the URL, names without a dot, and the names of private networks such as `localhost`, `*.local` and `*.internal`. It cannot refuse a public name with a private address. The native server refuses this name.

### A webhook sender

| Attempt | Check |
| --- | --- |
| Start a workflow without the secret | A signature or a token, compared in constant time. With the scheme `none`, the random part of the address is the only credential |
| Send a delivery again | `dedupeField` in the trigger, and a time limit for signatures with a time. **Without `dedupeField`, a repeated delivery starts another run** |
| Send very much | `workflowLimits.inputBytes` for each delivery, `workflowLimits.maxQueuedPerWorkflow` for the runs that wait and `workflowLimits.refusedBytes` for the payloads of refused runs |
| Approve a step with a link | The link has a random token. Opening it only shows a page. The answer needs a click |

An approval link needs no sign-in, so **everybody who has the link can decide**. The address of an open webhook works in the same way. Both can appear in the log of a proxy.

A package route decides itself whether it accepts a request.

### Another program or user on the same computer

- A program of the same user can read the keys, the store and the profile of the app. Nothing here protects against it.
- Another user cannot open the key files. On Windows the server [checks this at the start](operations.md#key-files-on-windows). A folder that the server creates is private too. A folder that you create yourself keeps the rights that you give it, and on Windows the server [warns](operations.md#data-folders-on-windows) if every account can read it. A drive without file permissions, such as FAT, protects nothing, and the server warns about that.
- Another user of the computer can reach a server on `127.0.0.1`. An `OPEN` server lets this user read and change everything.

## The desktop apps

| Attempt | Check |
| --- | --- |
| Show another site in the window | The window stays on its own origin. A link opens in the system browser |
| Start another program with a link | Only `https` addresses, and `http` on the same computer |
| Write a file without the user | A save dialog for each download |
| Change the installed files | `ph-window` checks the digests of its files at each start. This finds mistakes. It does not stop somebody who can also change the program |
| Give the app a false update | The Tauri app accepts only an archive with the signature of the key that its build named. `ph-window` and `ph-desktop` have no updates |

A bundle has an ad hoc signature unless you [sign it](desktop.md#sign-an-installer). macOS and Windows then warn the user, and nothing shows who made the app.

## The router

`ph-router` sends the requests of one user to several servers. **Create one router for each user**, because the token is part of its connections. It gives no rights. Each server checks the caller itself. A server that answers for a document can give a wrong answer, so list only servers that you trust.

## What nothing here protects

- **The server operator.** They can read every document and every credential of their server.
- **Data at rest**, except the credentials in the encrypted store. Encrypt the disk, the database, the bucket and the backups.
- **Many clients at once.** The limits protect one process from a few of them.
- **A compromised dependency** in the build.
- **A user who approves the wrong thing**, such as a package, a peer or a wallet request.

## Checklist for a server that others reach

1. Set `authorization.policy` to `ADMIN_ONLY` or `DOCUMENT_PERMISSIONS`, and set `authorization.admins`.
2. Keep `authorization.protectedByDefault` on. Turn on `authorization.requireAuthenticatedCaller` if nobody needs to read without an account.
3. Put a proxy with TLS in front, set `server.publicUrl`, and limit the requests and connections of each address there.
4. List the origins of your sites in `server.origins`. Do not use `*`.
5. Set `authorization.audience` if all clients can send one, and `node.requireCredentials` if the author of an edit must be proven.
6. Set `attachments.maxAccountBytes` and `attachments.maxTotalBytes`. Callers without an account can store 1 GiB together on an `OPEN` server, see `attachments.maxAnonymousBytes`.
7. Give the server a system user or a container of its own, and review each package.
8. Encrypt the disk and the backups, and practice the [recovery](operations.md#backup-and-recovery-drill).
9. Open the server without a token and check what you see.
