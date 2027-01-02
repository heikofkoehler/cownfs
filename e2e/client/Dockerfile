# Linux kernel NFSv4.0 client. Must run privileged (mount(2)).
FROM debian:bookworm-slim
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      nfs-common netbase fio python3 xz-utils coreutils procps ca-certificates \
      less vim-tiny strace \
 && rm -rf /var/lib/apt/lists/*
COPY e2e/client/ /e2e/
RUN chmod +x /e2e/*.sh
ENTRYPOINT ["/e2e/run-client.sh"]
