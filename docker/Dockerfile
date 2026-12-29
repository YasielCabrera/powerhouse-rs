# syntax=docker/dockerfile:1
# Switchboard with Node for the packages. Build it from the repository root:
#   docker build -f docker/Dockerfile -t powerhouse-switchboard .
# The smaller one has no Node, no shell and no package manager:
#   docker build -f docker/Dockerfile --target slim -t powerhouse-switchboard:slim .

# The version is the one in rust-toolchain.toml. scripts/container.mjs checks it.
FROM rust:1.100.1-slim-trixie AS build
# A compiler job can need 1 GB of memory. Use fewer jobs on a small machine.
ARG CARGO_BUILD_JOBS
ARG TARGETARCH
# The image has the compiler but not the other components of the toolchain file.
ENV RUSTUP_TOOLCHAIN=1.100.1
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake g++ make perl pkg-config \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /source
COPY . .
# Some arm64 systems have memory pages of 64 KB, and a server for smaller ones
# does not start there.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/source/target,id=target-$TARGETARCH \
    if [ -z "$CARGO_BUILD_JOBS" ]; then unset CARGO_BUILD_JOBS; fi \
 && if [ "$TARGETARCH" = arm64 ]; then export JEMALLOC_SYS_WITH_LG_PAGE=16; fi \
 && cargo build --locked --release -p ph-switchboard \
 && cp target/release/ph-switchboard /ph-switchboard
# The folders of both images. The empty one is the working directory, so that no
# .env or project file is found by chance.
RUN mkdir -p /image/app /image/data /image/etc/powerhouse /image/usr/share/doc/powerhouse \
 && cp docker/switchboard.json /image/etc/powerhouse/ \
 && cp LICENSE /image/usr/share/doc/powerhouse/ \
 && chown 1000:1000 /image/data

# It has the C library of the build, the certificates and the time zones. The
# server runs models and packages that need no Node. A platform asks /health
# and /ready itself, so there is no HEALTHCHECK.
FROM gcr.io/distroless/cc-debian13 AS slim
COPY --from=build /image /
COPY --from=build /ph-switchboard /usr/local/bin/ph-switchboard
WORKDIR /app
ENV PH_SWITCHBOARD_CONFIG=/etc/powerhouse/switchboard.json \
    PH_SWITCHBOARD_HOST=0.0.0.0 \
    PH_SWITCHBOARD_PORT=4001 \
    PH_USER_DATA_DIR=/data
VOLUME /data
EXPOSE 4001
USER 1000:1000
STOPSIGNAL SIGTERM
ENTRYPOINT ["ph-switchboard"]

FROM node:24-trixie-slim
# Without certificates the server cannot start a client for HTTP or HTTPS. TZ needs tzdata.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /image /
COPY --from=build /ph-switchboard /usr/local/bin/ph-switchboard
COPY docker/healthcheck.mjs /usr/local/lib/powerhouse/healthcheck.mjs
WORKDIR /app
ENV NODE_ENV=production \
    PH_SWITCHBOARD_CONFIG=/etc/powerhouse/switchboard.json \
    PH_SWITCHBOARD_HOST=0.0.0.0 \
    PH_SWITCHBOARD_PORT=4001 \
    PH_USER_DATA_DIR=/data
VOLUME /data
EXPOSE 4001
# The user `node` of the base image. A number lets Kubernetes check it.
USER 1000:1000
# /health also answers while the server waits for its store. Use /ready to
# decide about traffic.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --start-interval=2s --retries=3 \
    CMD ["node", "/usr/local/lib/powerhouse/healthcheck.mjs"]
STOPSIGNAL SIGTERM
ENTRYPOINT ["ph-switchboard"]
