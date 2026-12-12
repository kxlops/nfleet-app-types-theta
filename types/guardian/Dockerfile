FROM ubuntu@sha256:496754492fb28b4d3049432f2ca787449331e23fb14f0dd3fffea86bf5a93eb4

# Official Linux binaries observed 2026-11-15: version 4.1.4, revision f60ce0c.
# Vendor URLs are mutable; a changed response fails the build until this package is updated.
ARG THETA_SHA256=94370f80fde7c52e132d051ed93d89b58fc0f3cf6f6ba222920603e13708d52a
ARG THETACLI_SHA256=358e6dec2b0c27560a9de1037c7b13c3bf448c2b2f9b98538f9c0f03ad3cd5c7
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl python3 \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fSL --retry 3 https://theta-downloader.s3.amazonaws.com/binary/linux/theta -o /usr/local/bin/theta \
    && curl -fSL --retry 3 https://theta-downloader.s3.amazonaws.com/binary/linux/thetacli -o /usr/local/bin/thetacli \
    && echo "${THETA_SHA256}  /usr/local/bin/theta" | sha256sum -c - \
    && echo "${THETACLI_SHA256}  /usr/local/bin/thetacli" | sha256sum -c - \
    && chmod 0755 /usr/local/bin/theta /usr/local/bin/thetacli \
    && /usr/local/bin/thetacli version
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp
WORKDIR /theta
USER 1000:1000
STOPSIGNAL SIGINT
