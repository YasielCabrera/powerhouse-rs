# syntax=docker/dockerfile:1
# The companion of a server in a Worker: ph-extension-host with Node. Build it
# from the repository root:
#   docker build --platform linux/amd64 -f docker/companion.Dockerfile -t powerhouse-companion .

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
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/source/target,id=target-$TARGETARCH \
    if [ -z "$CARGO_BUILD_JOBS" ]; then unset CARGO_BUILD_JOBS; fi \
 && cargo build --locked --release -p ph-extensions --bin ph-extension-host \
 && cp target/release/ph-extension-host /ph-extension-host

FROM node:24-trixie-slim AS node

# Node alone, without npm and the headers.
FROM debian:trixie-slim
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=build /ph-extension-host /usr/local/bin/ph-extension-host
COPY LICENSE /usr/share/doc/powerhouse/LICENSE
ENV NODE_ENV=production PH_EXTENSION_HOST_LISTEN=0.0.0.0:8788
EXPOSE 8788
WORKDIR /tmp
USER 1000:1000
STOPSIGNAL SIGTERM
ENTRYPOINT ["ph-extension-host"]
