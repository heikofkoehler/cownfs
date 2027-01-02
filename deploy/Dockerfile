# The server image. Build it from the root of the repository:
#   docker build -f deploy/Dockerfile -t churnfs-deploy-server .
# Both bases are pinned. For the security fixes of a base, change its digest.
FROM rust:1.101.0-bookworm@sha256:2c873f08f668851095c2df73442a1a3097ba696d5a3ad46b05b52b69cf6b2e19 AS builder
WORKDIR /src
# By name, not the whole checkout: deploy/.env must not get into any layer.
COPY Cargo.toml Cargo.lock ./
COPY crates crates
# All programs but the experimental data server. A new one comes along by itself.
RUN cargo build --release --locked --bins -p churnfs-nfs -p churnfs-mkfs -p churnfs-fsck \
 && mkdir /out \
 && find target/release -maxdepth 1 -type f -perm -u+x -name 'churnfs-*' ! -name churnfs-ds \
      -exec cp {} /out/ \;

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
# tini: process 1 ignores a signal that it has no handler for, and the server
# has none while it waits for a volume. curl: health, and moves on loopback.
RUN apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends ca-certificates curl tini \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10049 churnfs \
 && useradd --system --uid 10049 --gid 10049 --no-create-home --home-dir /nonexistent \
      --shell /usr/sbin/nologin churnfs \
 && install -d -o churnfs -g churnfs -m 0700 /var/lib/churnfs
COPY --from=builder /out/ /usr/local/bin/
USER 10049:10049
EXPOSE 2049
# No VOLUME: an anonymous volume looks like a disk that lasts and is gone with
# the container.
# Nor can the server tell whether a directory in here lasts. So it waits for the
# bucket (--durability s3) until a --log-dir after this one names a volume that does.
ENTRYPOINT ["/usr/bin/tini", "--", "churnfs-server", "--log-dir", "none"]
ARG REVISION=unknown
LABEL org.opencontainers.image.revision=$REVISION
