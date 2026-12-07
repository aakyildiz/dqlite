# Minimal reproductions: stock upstream libdqlite (no workload patch) and the
# dqrepro program (Go, Antithesis-instrumented), in one container.
ARG DQLITE_REPO=https://github.com/canonical/dqlite
ARG GO_DQLITE_REPO=https://github.com/canonical/go-dqlite
ARG DQLITE_COMMIT=ab62a0d8a7aef089c518fc860ca663afd4c31ea3
ARG GO_DQLITE_COMMIT=24e5a1631ec875e02d2b113cd108f2559efb4761

FROM debian:trixie-slim AS dqlite
ARG DQLITE_REPO
ARG DQLITE_COMMIT
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates git clang make autoconf automake libtool pkg-config \
      libuv1-dev libsqlite3-dev liblz4-dev && rm -rf /var/lib/apt/lists/*
RUN git clone "$DQLITE_REPO" /src/dqlite && \
    git -C /src/dqlite checkout -q "$DQLITE_COMMIT"
RUN cd /src/dqlite && autoreconf -i >/dev/null && \
    CC=clang CFLAGS="-g -O2" ./configure --prefix=/usr/local --disable-static >/dev/null && \
    make -j"$(nproc)" libdqlite.la >/dev/null && \
    make install-libLTLIBRARIES install-includeHEADERS install-pkgconfigDATA >/dev/null

FROM golang:1-trixie AS go
ARG GO_DQLITE_REPO
ARG GO_DQLITE_COMMIT
RUN apt-get update && apt-get install -y --no-install-recommends \
      libuv1-dev libsqlite3-dev liblz4-dev && rm -rf /var/lib/apt/lists/*
COPY --from=dqlite /usr/local/lib/ /usr/local/lib/
COPY --from=dqlite /usr/local/include/ /usr/local/include/
RUN git clone "$GO_DQLITE_REPO" /src/go-dqlite && \
    git -C /src/go-dqlite checkout -q "$GO_DQLITE_COMMIT"
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@latest
WORKDIR /src/dqrepro
COPY dqrepro/go.mod dqrepro/go.sum ./
RUN go mod download
COPY dqrepro/*.go ./
ENV CGO_ENABLED=1 PKG_CONFIG_PATH=/usr/local/lib/pkgconfig
RUN mkdir -p /out /symbols && \
    go build -tags libsqlite3 -toolexec=antithesis-go-toolexec -o /out/dqrepro . && \
    test "$(go tool nm /out/dqrepro | grep -c 'voidstarHandler).init_coverage')" -gt 0 && \
    echo "dqrepro instrumentation: OK"

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      libuv1 libsqlite3-0 liblz4-1 ca-certificates procps && rm -rf /var/lib/apt/lists/*
COPY --from=dqlite /usr/local/lib/libdqlite.so* /usr/local/lib/
RUN ldconfig
COPY --from=go /out/dqrepro /usr/local/bin/dqrepro
COPY --from=go /symbols /symbols
COPY test/ /opt/antithesis/test/v1/repros/
RUN chmod 755 /opt/antithesis/test/v1/repros/*
CMD ["dqrepro", "idle"]
