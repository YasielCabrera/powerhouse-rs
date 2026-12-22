# Deploy a Rust server

This guide runs a Switchboard in a container. The [operations guide](operations.md) describes the settings of the server, and all of them also apply here.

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

`docker/.env` has the values that the compose file names. Put any other [variable of the server](operations.md#configuration-and-services) in `docker/switchboard.env`. A variable that the compose file names, such as `AUTH_ENABLED`, has no effect there. Both files can have secrets, and git ignores them.

## Use the image

```sh
docker build -f docker/Dockerfile -t powerhouse-switchboard .
```

The image has the server, Node 24 for packages, and nothing else to configure it. It has no `ph-rs`. For maintenance such as a [backup](operations.md#backup-and-recovery-drill), stop the container and run `ph-rs` with the same store.

| Part of the image | Value |
| --- | --- |
| Address | `PH_SWITCHBOARD_HOST=0.0.0.0` and `PH_SWITCHBOARD_PORT=4001` |
| Data | `PH_USER_DATA_DIR=/data`. Mount a volume there, also with PostgreSQL. It holds the identity of the server, its attachments and the tables of packages |
| Settings file | `PH_SWITCHBOARD_CONFIG=/etc/powerhouse/switchboard.json`. The file of the image only turns on [drives from TypeScript](operations.md#drives-from-typescript), which Connect needs |
| User | `1000:1000`, not root. The volume must belong to this user |
| Root file system | It can be read-only. Only `/data` and `/tmp` must be writable |
| Health check | `/health` on the port of the server |

**An `OPEN` server does not start on a network address by default.** In a container every address is a network address. Turn on sign-in with `AUTH_ENABLED=true` and `ADMINS`, or set `PH_ALLOW_PUBLIC_OPEN=true` to accept that everybody who reaches the port can read and write.

## Add packages

The server never downloads a package. A package gets into the container as a folder that holds the approved files and the manifest `powerhouse.json`, and the settings file names the manifest.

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

One server at a time writes to a store. [One writer for each store](operations.md#one-writer-for-each-store) has the rules. For containers they mean:

- **Stop the old container before the new one starts.** `docker compose up` does this when it replaces a container. In Kubernetes, use one replica and the `Recreate` strategy. A rolling update never ends, because the new server gets ready only after the old one has stopped.
- **Give the server time to stop.** After `SIGTERM` it waits up to `server.drainSeconds` for the open requests, and then as long for background work. The default is 30. Most stops take less than a second. Docker kills a container after 10 seconds unless you set more. The compose file sets `stop_grace_period: 75s`. Set `terminationGracePeriodSeconds: 75` in Kubernetes.
- **After a crash, wait for the lease.** The new server answers `/health` and waits up to 35 seconds for the lease of the old one.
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

## Connect on another address

The compose file sets both sides of the connection. If you change one address, change its pair:

- `PH_SWITCHBOARD_ORIGINS` of the server lists the address of Connect. Without it, the browser may not use the server.
- `PH_SWITCHBOARD_PUBLIC_URL` is the address of the server that browsers use. The compose file also gives it to Connect as its first drive server, in `PH_CONNECT_CONFIG_JSON`.

The Connect image of TypeScript runs the TypeScript worker in the browser. To serve Connect with the Rust worker from the server itself, build [a site](connect.md#deploy-or-replace-a-site), mount the ZIP file and set `PH_CONNECT_BUNDLE` and `PH_CONNECT_SHA256`.

## Collect metrics and errors

Set `PH_METRICS_ADDRESS=0.0.0.0:9464` and `PH_METRICS_TOKEN`, and do not publish the port. Prometheus then [scrapes the server](operations.md#scrape-the-metrics) over the container network. [Traces and error reports](operations.md#metrics-traces-and-error-reports) have variables of their own.
