# Deploy a Rust server

This guide runs a Switchboard in a container. [Choose where a server runs](serverless.md) compares this with the other ways. The [operations guide](operations.md) describes the settings of the server, and all of them also apply here.

No image is published. Build it from a checkout of this repository. [A script](../scripts/container.mjs) runs the setups of this guide with the real image, and CI runs the script. See [the checks](qualification.md#hosted-checks).

## Start the server with PostgreSQL and Connect

[compose.yml](../docker/compose.yml) starts a server, PostgreSQL and the Connect image of TypeScript on one computer. It needs only environment variables:

```sh
echo "POSTGRES_PASSWORD=$(openssl rand -hex 24)" > docker/.env
docker compose -f docker/compose.yml up --detach --wait
curl http://localhost:4001/ready
```

Connect is at `http://localhost:3000` and the server at `http://localhost:4001`. Both ports are open only on this computer. The first build compiles the server and takes several minutes. On a machine with less than 8 GB of memory, build with `--build-arg CARGO_BUILD_JOBS=2`.

**Everybody who reaches the server can read and write until you turn on sign-in.** Do this before another computer can reach it. Add these lines to `docker/.env`, and start again with the same command:

```sh
AUTH_ENABLED=true
ADMINS=0x1111111111111111111111111111111111111111
```

`docker/.env` has the values that the compose file names. Put any other [variable of the server](settings.md#environment-variables) in `docker/switchboard.env`. A variable that the compose file names, such as `AUTH_ENABLED`, has no effect there. Both files can have secrets, and git ignores them.

## Use the image

```sh
docker build -f docker/Dockerfile -t powerhouse-switchboard .
```

The image has the server, Node 24 for packages, and nothing else to configure it. It has no `ph-rs`. For maintenance such as a [backup](operations.md#backup-and-recovery-drill), stop the container and run `ph-rs` with the same store.

**A smaller image has no Node.** It has about 100 MB of files instead of 300 MB, so a platform starts it faster:

```sh
docker build -f docker/Dockerfile --target slim -t powerhouse-switchboard:slim .
```

It runs everything except packages with TypeScript code that needs Node. [Some models run without it](packages.md#run-a-typescript-model-without-node). It also has no shell and no health check of its own, so let the platform ask `/health` and `/ready`.

| Part of both images | Value |
| --- | --- |
| Address | `PH_SWITCHBOARD_HOST=0.0.0.0` and `PH_SWITCHBOARD_PORT=4001` |
| Data | `PH_USER_DATA_DIR=/data`. Mount a volume there, also with PostgreSQL. It holds the identity of the server, its attachments and the tables of packages |
| Settings file | `PH_SWITCHBOARD_CONFIG=/etc/powerhouse/switchboard.json`. The file of the image only turns on [drives from TypeScript](operations.md#drives-from-typescript), which Connect needs |
| User | `1000:1000`, not root. The volume must belong to this user |
| Root file system | It can be read-only. Only `/data` and `/tmp` must be writable |
| Health check | `/health` on the port of the server. Only the image with Node has it |

**An `OPEN` server does not start on a network address by default.** In a container every address is a network address. Turn on sign-in with `AUTH_ENABLED=true` and `ADMINS`, or set `PH_ALLOW_PUBLIC_OPEN=true` to accept that everybody who reaches the port can read and write.

## Add packages

The server never downloads a package. A package gets into the container as a folder that holds the approved files and the manifest `powerhouse.json`, and the settings file names the manifest.

For a package from a registry, run [`ph-rs package add NAME --at-start --switchboard-config switchboard.json`](packages.md#add-a-published-package-to-a-server) on a computer with the operating system and the architecture of the container. It writes the files to `ph-packages` beside the settings file, and the settings name them with relative paths. Copy both to `/etc/powerhouse/`. For a package of your own:

1. Build the package with `ph-rs package import SOURCE packages/boards --name @team/boards --standalone`, on a computer with the operating system and the architecture of the container. See [move a package to another machine](packages.md#move-a-package-to-another-machine).
2. Write `switchboard.json` with the paths in the container:

   ```json
   {
     "node": {
       "documentDrive": true,
       "packages": ["/packages/boards/powerhouse.json"]
     }
   }
   ```

3. Put both into an image of your own, so that the server and its packages change together:

   ```dockerfile
   FROM powerhouse-switchboard
   COPY packages /packages
   COPY switchboard.json /etc/powerhouse/switchboard.json
   ```

You can also mount them read-only at the same paths. The files must be readable for the user `1000`. A package reads only the [variables that you list](operations.md#give-variables-to-a-package).

## Restart, replace and upgrade the container

One server at a time writes to a store, unless you [run several with one store](#run-several-servers-with-one-store). [One writer for each store](operations.md#one-writer-for-each-store) has the rules. For containers they mean:

- **Stop the old container before the new one starts.** `docker compose up` does this when it replaces a container. In Kubernetes, use one replica and the `Recreate` strategy. A rolling update never ends, because the new server gets ready only after the old one has stopped.
- **Give the server time to stop.** After `SIGTERM` it waits up to `server.drainSeconds` for the open requests, and then as long for background work. The default is 30. The rest, such as the end of the packages, the last writes and the return of the lease, takes at most 15 seconds more. Packages end at the same time, and one that hangs is given up, so it does not delay the next server. Most stops take less than a second. A stop during the start also gives the lease back, so the next start does not wait for it. Docker kills a container after 10 seconds unless you set more. The compose file sets `stop_grace_period: 75s`. Set `terminationGracePeriodSeconds: 75` in Kubernetes.
- **After a crash, a new server on SQLite starts at once** if the data is on a [local file system](operations.md#a-start-after-a-crash). Otherwise, and on PostgreSQL, it answers `/health` and waits up to 35 seconds for the lease of the old one.
- **Use `/health` for restarts and `/ready` for traffic.** `/health` also answers 200 while the server waits for its store or lost its database. A restart would not help then.

```yaml
# Part of a Kubernetes Deployment
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 75
      securityContext: { runAsNonRoot: true, runAsUser: 1000, fsGroup: 1000 }
      containers:
        - name: switchboard
          image: registry.example.org/team/switchboard:1
          ports: [{ containerPort: 4001 }]
          livenessProbe: { httpGet: { path: /health, port: 4001 } }
          readinessProbe: { httpGet: { path: /ready, port: 4001 } }
          volumeMounts: [{ name: data, mountPath: /data }]
```

This part is an example. The checks of this repository do not run Kubernetes.

## Serve HTTPS

The server speaks HTTP only. A proxy in front of it has the certificate. TypeScript can also serve HTTPS itself with `server.https`, and a host with this setting stops [an import](operations.md#run-a-host) with an error that points here.

[compose.https.yml](../docker/compose.https.yml) adds [Caddy](https://caddyserver.com), which gets and renews the certificates. Two names must point to the computer, and ports 80 and 443 must be open to the internet. This makes the server public, so it does not start [without sign-in](#start-the-server-with-postgresql-and-connect). Turn that on, and add the names to `docker/.env`:

```sh
SWITCHBOARD_DOMAIN=switchboard.example.org
CONNECT_DOMAIN=connect.example.org
```

```sh
docker compose -f docker/compose.yml -f docker/compose.https.yml up --detach --wait
curl https://switchboard.example.org/ready
```

[The Caddyfile](../docker/Caddyfile) has one short block for each name:

```caddyfile
switchboard.example.org {
	reverse_proxy switchboard:4001
}
```

- `PH_SWITCHBOARD_PUBLIC_URL` must be the HTTPS address. The server uses it for drive links, attachment links, webhooks and sign-in, and the request headers of a proxy cannot change it. The compose file sets it.
- WebSockets, event streams and uploads work without another setting. For another proxy, turn on WebSocket upgrades, do not buffer responses, and allow bodies as large as [the limits of the server](operations.md#request-limits).
- Do not publish port 4001 on a public address, so that nobody goes around the proxy.
- To try it without a public name, use `switchboard.localhost` and `connect.localhost`. Caddy then makes a certificate that your browser does not know.

## Run several servers with one store

With `PH_INSTANCES=many` several copies of the same container share one PostgreSQL database. Each copy answers every request, so any load balancer works, and a rolling update needs no pause. [Several servers with one store](operations.md#several-servers-with-one-store) has the rules. For containers they mean:

- **Give each copy the same variables**: `PH_REACTOR_DATABASE_URL`, `PH_IDENTITY_STORE=store`, `PH_RENOWN_PRIVATE_KEY`, and `PH_WORKFLOWS_SECRETS_MASTER_KEY` if you use workflows.
- **Keep files in S3** with `PH_ATTACHMENT_STORAGE=s3`. The folder `/data` then has nothing that must survive, so the copies need no volume.
- **Bring packages with the image.** A package that you install later goes to all copies that run, but a new copy has to load it from its registry.
- **Use the strategy `RollingUpdate`** with `replicas: 2` or more. For a version that changes how records are stored, set `replicas: 0` first.
- **On a platform that stops containers without requests**, such as Vercel or Cloud Run, set `PH_ROLE=requests` on the copies with an address, and run one more copy with `PH_ROLE=background` that always stays. If nothing can always stay, let a timer of the platform [call `/operator/run-due`](operations.md#separate-the-requests-from-the-background-work) each minute.
- **Count the connections.** Each copy opens up to `REACTOR_DB_POOL_SIZE_HOST` connections, 8 by default. Behind a pooler in transaction mode, add `statement-cache-capacity=0` to the URL.

## Deploy to Vercel, Cloud Run or Fly.io

`ph-rs cloud` makes a project with the files of the platform, and deploys it with the tool of the platform. For Cloudflare, use [the Worker](serverless.md#the-first-deployment).

**No command was tested on a real account.** The tests run the containers of a project for Vercel [on one computer](qualification.md#several-servers), and check the commands with false tools that record their calls.

| Platform | What the project has | Tool |
| --- | --- | --- |
| `vercel` | A service for requests, and a daemon for the background work. They share PostgreSQL and a bucket | `vercel` 64.6 or later |
| `cloudrun` | The same, as two services of Cloud Run | `gcloud` |
| `fly` | One machine with SQLite and its files on a volume. The simplest one | `fly` |

**Before you start**, build [the image](#use-the-image) for `linux/amd64`, and push it to a registry that the platform can read. The target `slim` is enough without TypeScript packages. For Vercel and Cloud Run you also need a PostgreSQL database and an S3 bucket.

1. Make the project. Take a region near the database, because each request asks it several times:

   ```sh
   ph-rs cloud init team-docs --platform vercel \
     --image registry.example.org/switchboard:1 --region fra1 \
     --admin 0x1111111111111111111111111111111111111111 \
     --bucket https://s3.eu-central-1.amazonaws.com/team-files
   cd team-docs
   ```

   For Cloud Run, also name your Google Cloud project with `--project`. Fly.io needs no `--bucket`. If you have several teams at Vercel or organizations at Fly.io, name one with `--organization`.
2. Write the missing values into `.prod.vars`: the URL of the database and the two keys of the bucket. Git does not take this file. It also has the identity of the server, so keep a copy at a safe place.
3. Look at the plan. This needs no account, and it shows no secret:

   ```sh
   ph-rs cloud deploy --dry-run
   ```

4. Sign in with the tool of the platform, and deploy:

   ```sh
   ph-rs cloud deploy
   ```

You can interrupt the command and run it again. It stores only secrets that the platform does not have. To change one, use the tool of the platform. For a new version of the server, change the tag of the image in the project and deploy again. The settings are in `server/switchboard.json`, and the [operations guide](operations.md) describes them.

**What your account pays for while nobody edits:**

| Platform | Always | As long as somebody is connected |
| --- | --- | --- |
| Vercel | The daemon, PostgreSQL and the bucket | A copy for requests. Its memory counts during each open subscription, and its processor only while it works |
| Cloud Run | The background service, PostgreSQL and the bucket | A copy for requests. An open subscription counts as a request that runs |
| Fly.io | The machine and its volume | Nothing more |

A Connect that stays open in a browser has a subscription, so one open tab keeps a copy awake. Without the background copy, schedules, workflow runs and links to other servers stand still.

**The limits of the platforms:**

- **A connection ends after some time**: 800 seconds on Vercel and an hour on Cloud Run. The project sets `server.limits.connectionSeconds` a little lower. The server then [ends it with a code that means "try again"](operations.md#request-limits), and the clients open it again without a lost change.
- **Vercel needs the plan Pro or Enterprise.** The plan Hobby allows only 300 seconds. If you use fewer, set `maxDuration` in `vercel.json` and `connectionSeconds` 30 seconds below it.
- **Vercel takes at most 4.5 MB in a request, and Cloud Run 32 MiB.** Files go directly to the bucket. TypeScript clients that send more need [a second address](operations.md#run-on-a-platform-with-small-requests), which you name with `--sync-url`. `ph-rs` warns if there is none.
- **Without `--bucket`, a server on Vercel or Cloud Run takes no attachments.** `ph-rs` warns about this, too.
- **Each copy opens at most 4 connections to PostgreSQL**, and only when it needs them. A database with the usual limit of 100 has enough for 24 copies, and one that allows 25 for 5. `SHOW max_connections` tells the limit. The number is `node.postgresConnections` in the settings. With 2, a copy reads for one request at a time. For many copies, put a pooler such as PgBouncer in front of it, and add `statement-cache-capacity=0` to the URL. [Tables of packages](operations.md#several-servers-with-one-store) then need `DATABASE_URL` with the direct address. Write it into `.prod.vars`.
- **The volume of Fly.io belongs to one machine.** Do not add a second machine. Fly.io makes a snapshot of the volume each day. Make [backups](operations.md#backup-and-recovery-drill) if a day is too much to lose.

## Spread drives over several servers

One server holds a drive with all its documents. A Worker does this by itself with [several objects](worker.md#several-objects). For more capacity of native servers, run several servers with a store each, and put the [load balancer of TypeScript](https://github.com/powerhouse-inc/powerhouse/tree/9d50bea2271f1350df2ad9ae87afeef76e9be629/apps/switchboard-lb) in front of them. It works with Rust servers without a change to its code. It selects a server from the `Drive-Id` header, so requests for one drive always reach the same server.

1. Give each server its own database and data directory. Two servers of one store do not share the work by default: [the second one only waits](operations.md#one-writer-for-each-store).
2. List the servers in `conf/upstreams.conf` of the balancer, with `max_fails=0`. The balancer sends the name `switchboards` in the `Host` header. A Rust server accepts it, because it has no dot. Set `server.allowedHosts` if you use another name with a dot.
3. Set `PH_SWITCHBOARD_PUBLIC_URL` of each server to the address of the balancer, or to an address of its own [if you use webhooks, attachments or drive links](#what-the-balancer-sends-where).
4. Send `Drive-Id` with every GraphQL request about a drive. To create a drive, choose its ID first and send `createDocument` with that ID in the document and in the header. The balancer then selects the server that keeps the drive. `newDocument()` of the TypeScript client makes the document.

### What the balancer sends where

| Request | Result |
| --- | --- |
| `/graphql` with `Drive-Id` | The server of the drive answers. If that server does not have the drive, it answers 421 with `{"error":"wrong-shard"}` |
| `/graphql` without `Drive-Id` | The servers take turns, counted in each nginx process. Each one knows only its own drives |
| `/graphql/stream` with `Drive-Id` | As `/graphql`. Browsers can use it for live changes |
| `/graphql/subscriptions` | **A WebSocket can reach the wrong server.** The balancer does not read `Drive-Id` here, so the servers take turns |
| `/d/{drive}` | The servers take turns, so a link gets 404 when the turn is at a server without the drive |
| `/webhooks/{token}` | The token selects the server, not the drive. A server knows only the tokens of its own store, so **a delivery can reach the wrong server and get 404** |
| `/api`, the routes of packages | `Drive-Id` selects the server. Without it, each request reaches any server |
| `/workflows`, `/attachments`, `/mcp`, `/explorer` | The balancer has no route for them and answers 404 |

To send each WebSocket to the server of its drive, add this line to the location `/graphql/subscriptions` in `conf/routes.conf`:

```nginx
rewrite_by_lua_block { require("route").from_header() }
```

Rust clients send `Drive-Id` when they open a WebSocket. A browser cannot set this header, so use `/graphql/stream` there.

For webhooks, give each server a public address that does not go through the balancer, and set it as `PH_SWITCHBOARD_PUBLIC_URL` of that server. Drive links and attachment links then use this address too.

**Use `/ready` to find a server that stops.** The balancer asks each server for `/health`, which answers 200 until the process ends and also during a wait for the store. `/ready` answers 503 in both cases. The balancer shows the result on its status page only: it keeps sending requests to a server that is down, and never moves a drive to another server.

- If the host refuses the connection, the client gets 503 at once.
- If the host does not answer at all, each request first waits for the connect timeout of nginx, 60 seconds by default. Set `proxy_connect_timeout` in the balancer to shorten it.
- `/health` of the balancer does not describe the servers.

**Adding or removing a server changes the server of some drives.** The balancer moves no data. Move those drives [to their new server](operations.md#move-one-collection-between-servers) first.

[A check](../interop/balancer.mjs) runs two Rust servers behind the balancer. It tests GraphQL, streams, WebSockets, drive links, missing routes and a stopped server. It does not test webhooks or package routes.

## Connect on another address

The compose file sets both sides of the connection. If you change one address, change its pair:

- `PH_SWITCHBOARD_ORIGINS` of the server lists the address of Connect. Without it, the browser may not use the server.
- `PH_SWITCHBOARD_PUBLIC_URL` is the address of the server that browsers use. The compose file also gives it to Connect as its first drive server, in `PH_CONNECT_CONFIG_JSON`.

The Connect image of TypeScript runs the TypeScript worker in the browser. To serve Connect with the Rust worker from the server itself, build [a site](connect.md#deploy-or-replace-a-site), mount the ZIP file and set `PH_CONNECT_BUNDLE` and `PH_CONNECT_SHA256`. `PH_CONNECT_CONFIG_JSON` then belongs to the server and [changes the settings of the site](connect.md#change-the-settings-of-one-deployment).

## Collect metrics and errors

Set `PH_METRICS_ADDRESS=0.0.0.0:9464` and `PH_METRICS_TOKEN`, and do not publish the port. Prometheus then [scrapes the server](operations.md#scrape-the-metrics) over the container network. [Traces and error reports](operations.md#metrics-traces-and-error-reports) have variables of their own.
