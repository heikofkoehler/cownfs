# The programs of the conformance runs, one image each. Both are fetched by
# commit and built in here; nothing of them is in this repository.
# Build context: this directory.
FROM debian:bookworm-slim AS fetch
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends git ca-certificates \
 && rm -rf /var/lib/apt/lists/*
# fetch <url> <commit> <directory>
RUN printf '%s\n' '#!/bin/sh' 'set -eu' \
      'git init -q "$3"; cd "$3"' \
      'git fetch -q --depth 1 "$1" "$2"' \
      'git checkout -q FETCH_HEAD' \
      'test "$(git rev-parse HEAD)" = "$2"' \
      'git log -1 --format="%H %cI"' > /usr/local/bin/fetch \
 && chmod +x /usr/local/bin/fetch

# pynfs, the NFSv4.0 server tests. The project lives at
# git://git.linux-nfs.org/projects/cdmackay/pynfs.git; the mirror has the
# same commit over https.
FROM fetch AS pynfs-src
ARG PYNFS_URL=https://github.com/kofemann/pynfs.git
ARG PYNFS_COMMIT=cd4701827a8261fedbfb4c6e39029fb9671321a6
RUN fetch "$PYNFS_URL" "$PYNFS_COMMIT" /pynfs

# Debian 12 has Python 3.11; pynfs needs xdrlib, which Python 3.13 dropped.
FROM debian:bookworm-slim AS pynfs
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      python3 python3-setuptools python3-ply python3-gssapi \
 && rm -rf /var/lib/apt/lists/*
COPY --from=pynfs-src /pynfs /pynfs
RUN cd /pynfs && python3 setup.py build
COPY *.sh *.py *-expected.txt /conformance/
ENTRYPOINT ["bash", "/conformance/run-pynfs.sh"]

FROM fetch AS pjdfstest-src
ARG PJDFSTEST_URL=https://github.com/pjd/pjdfstest.git
ARG PJDFSTEST_COMMIT=85a8aea9e685999ef0540392fd80535f873d7ff7
RUN fetch "$PJDFSTEST_URL" "$PJDFSTEST_COMMIT" /pjdfstest

FROM debian:bookworm-slim AS pjdfstest
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      autoconf automake gcc libc6-dev make python3 nfs-common netbase openssl procps \
 && rm -rf /var/lib/apt/lists/*
COPY --from=pjdfstest-src /pjdfstest /pjdfstest
RUN cd /pjdfstest && autoreconf -ifs && ./configure && make pjdfstest
COPY *.sh *.py *-expected.txt /conformance/
ENTRYPOINT ["bash", "/conformance/run-pjdfstest.sh"]
