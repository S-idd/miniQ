# MiniQ in Docker

For local use only. Nothing here is deployed or pushed to a registry.

## SECURITY

**The broker has NO authentication.** Anyone who can open a TCP connection to it can publish, subscribe and
acknowledge. Inside its container it listens on all interfaces.

- `docker-compose.yml` publishes every port on `127.0.0.1` only, and **it must stay that way**. A mapping
  written as `7070:7070` listens on every interface of your machine.
- **Do not expose the port to a network**: no wildcard binding, port forward, tunnel or reverse proxy.
- Loopback keeps other machines out, not your own. Any local process can connect, and on Docker Desktop a
  container can reach the published port through `host.docker.internal` (observed from a container of this
  stack).

The demo services have no authentication either.

## Images

| Image | Built from | Contents | Port |
|---|---|---|---|
| `miniq-server:dev` | `docker/Dockerfile.server` | the broker (`miniq-server.jar`) | 7070 |
| `miniq-demo-orders:dev` | `docker/Dockerfile.demo`, `MODULE=demo-orders` | the orders service | 8081 |
| `miniq-demo-notification:dev` | `docker/Dockerfile.demo`, `MODULE=demo-notification` | the notification service | 8082 |

Each is built in two stages (`maven:3.9-eclipse-temurin-21`, then `eclipse-temurin:21-jre`) and runs `java`
as PID 1 under the user `miniq` (uid 10001). The compose file drops all capabilities, sets
`no-new-privileges` and limits memory to `1g` for the broker and `512m` for each demo. The image builds skip
tests; CI runs them.

Healthchecks: the broker and `demo-orders` are checked with a TCP connect, `demo-notification` with
`GET /notifications`.

## Start

From the repository root:

```sh
docker compose up --build        # add -d to run in the background
```

The first build downloads all Maven dependencies and can take a long time. If Maven Central cuts a download
short or answers 429, run the command again: files already downloaded stay in the build cache.

Then try the flow from [DEMO.md](DEMO.md):

```sh
curl -i -X POST localhost:8081/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer":"alice","item":"coffee beans","quantity":2}'
curl -s localhost:8082/notifications
```

The demos find the broker through `MINIQ_HOST=miniq` and `MINIQ_PORT=7070`.

## Broker flags

| Flag | Default of the broker | In the compose file |
|---|---|---|
| `--port` | `7070` | `7070` |
| `--ack-timeout-ms` (100..300000) | `5000` | not set |
| `--max-in-flight` (positive) | `16` | not set |
| `--data-dir` | none (memory mode) | `/data` |
| `--fsync NONE\|EVERY_WRITE` (needs `--data-dir`) | `NONE` | `EVERY_WRITE` |

To change them, edit `command:` of the `miniq` service. The list replaces all default arguments, so keep
`--data-dir /data` if you want persistence. If you change `--port`, change the port mapping, `MINIQ_PORT` of
both demos and the broker healthcheck as well.

Without compose, arguments after the image name replace the defaults. This starts a memory-mode broker:

```sh
docker run --rm -p 127.0.0.1:7070:7070 miniq-server:dev --port 7070 --max-in-flight 8
```

## Data and limits

- The compose file stores the log in the named volume `miniq-data` (Docker prefixes the project name),
  mounted at `/data`.
- The compose file uses `--fsync EVERY_WRITE`: the broker forces each record to storage before it replies
  `OK`, whereas `NONE` hands it to the operating system without forcing it. For what that costs, see
  [BENCHMARKS.md](BENCHMARKS.md). Under Docker Desktop the storage is the virtual machine's disk;
  power-loss behaviour was not tested.
- With `--data-dir`, the broker accepts at most **256 MiB of payload in total**, over all topics and
  including acknowledged messages. The total is counted again from the data directory at startup, so a
  restart does not free it. Further publishes get `ERR PAYLOAD_LIMIT`. See
  [PERSISTENCE.md](PERSISTENCE.md).
- In **memory mode** (no `--data-dir`) every message stays in the Java heap, with no payload cap, and a
  restart loses everything.
- A request line is at most **65,536 bytes** including the newline. The largest payload is therefore
  65,526 minus the length of the topic name (65,525 bytes for a one-character topic). See
  [PROTOCOL.md](PROTOCOL.md).

## Stop and clean up

```sh
docker compose stop      # stop the containers, keep them and the data
docker compose down      # remove containers and network, keep the data volume
docker compose down -v   # also DELETE the data volume
```

A broker stopped this way exits with status 143 (128 + SIGTERM). Status 137 would mean it was killed.
Images and the build cache stay until you remove them.

## Smoke test

```sh
scripts/docker-smoke.sh
```

It needs Docker with Compose, bash and `curl`, but no Java. It uses its own compose project, `miniq-smoke`,
and **always removes that project's containers and data volume** when it ends. Ports 7070, 8081 and 8082
must be free, so stop your own stack first.

It builds the images and checks: health, loopback-only ports, non-root users and dropped capabilities, a raw
`PUBLISH` and the demo flow, offsets across a broker restart and a container replacement, a clean SIGTERM
stop, and a broker log without exceptions. It stops at the first `FAIL` and prints `ALL CHECKS PASSED` only
if every check passed. `BUILD_TIMEOUT` (seconds per image, default 1800) can be raised for slow networks.

## What was tested

On 2026-12-08, on macOS arm64 (Apple Silicon) with Docker Desktop. From `docker version`,
`docker buildx version` and `docker compose version`:

| Component | Version |
|---|---|
| Docker Desktop | 4.100.0 |
| Engine (client and server) | 29.9.3 |
| Buildx | v0.38.1 |
| Compose | v5.7.1 |

Sizes from `docker image ls` (disk usage / content size): `miniq-server:dev` 477MB / 114MB,
`miniq-demo-orders:dev` 514MB / 132MB, `miniq-demo-notification:dev` 514MB / 132MB.

Not tested:

- **amd64 images** were neither built nor run.
- Docker Engine on Linux, and Windows.
- The payload cap and memory exhaustion inside a container.
- **No CI job builds the images yet** (a follow-up).
