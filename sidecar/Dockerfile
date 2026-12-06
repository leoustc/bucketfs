FROM debian:bookworm-slim AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       build-essential pkg-config libfuse3-dev libcurl4-openssl-dev libssl-dev libexpat1-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY VERSION ./
COPY src/Makefile src/bucketfs.c ./src/
RUN make -C src CPPFLAGS=-DBUCKETFS_ENABLE_SIDECAR

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates curl fuse3 jq libssl3 libexpat1 util-linux \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /build/src/bucketfs /usr/local/bin/bucketfs
COPY sidecar/entrypoint.sh /usr/local/bin/bucketfs-sidecar
COPY sidecar/namespace.sh /usr/local/bin/bucketfs-namespace
RUN chmod 0755 /usr/local/bin/bucketfs-sidecar /usr/local/bin/bucketfs-namespace
ENTRYPOINT ["/usr/local/bin/bucketfs-sidecar"]
