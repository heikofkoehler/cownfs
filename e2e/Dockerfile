# Multi-stage image for the Compose e2e suite.
#   builder : workspace build (also used to run cargo tests inside the network)
#   server  : slim runtime with cownfs-server / mkfs / fsck
FROM rust:1-bookworm AS builder
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release -p cownfs-nfs -p cownfs-mkfs -p cownfs-fsck \
 && mkdir -p /out \
 && cp target/release/cownfs-server target/release/cownfs-mkfs target/release/cownfs-fsck /out/

FROM debian:bookworm-slim AS server
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/ /usr/local/bin/
COPY e2e/server-entrypoint.sh /usr/local/bin/server-entrypoint.sh
VOLUME /data
EXPOSE 2049 3049
ENTRYPOINT ["/usr/local/bin/server-entrypoint.sh"]
