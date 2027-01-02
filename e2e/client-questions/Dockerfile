# The questions to the Linux NFSv4.0 client (../client-questions.sh). The files
# are copied, not mounted: Colima does not share every directory of the host.
FROM debian:trixie-slim
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      nfs-common netbase python3 openssl ktls-utils kmod procps rsync iproute2 \
      util-linux \
 && rm -rf /var/lib/apt/lists/*
COPY *.py run.sh /q/
ENTRYPOINT ["bash", "/q/run.sh"]
