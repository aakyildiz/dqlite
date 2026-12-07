# dqlite node for Antithesis: libdqlite (with the embedded raft) built with
# clang coverage instrumentation and the antithesis patch, and the dqnode
# program built with the Antithesis Go instrumentor.
ARG DQLITE_REPO=https://github.com/canonical/dqlite
ARG GO_DQLITE_REPO=https://github.com/canonical/go-dqlite
ARG DQLITE_COMMIT=ab62a0d8a7aef089c518fc860ca663afd4c31ea3
ARG GO_DQLITE_COMMIT=24e5a1631ec875e02d2b113cd108f2559efb4761
ARG ANTITHESIS_CPP_SDK=v0.5.1

FROM debian:trixie-slim AS dqlite
ARG DQLITE_REPO
ARG DQLITE_COMMIT
ARG ANTITHESIS_CPP_SDK
ARG COVERAGE=antithesis
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates git curl clang lld llvm libclang-rt-dev make autoconf automake libtool pkg-config \
      libuv1-dev libsqlite3-dev liblz4-dev && rm -rf /var/lib/apt/lists/*
RUN git clone "$DQLITE_REPO" /src/dqlite && \
    git -C /src/dqlite checkout -q "$DQLITE_COMMIT"
COPY node/patch/dqlite-antithesis.patch /tmp/
RUN cd /src/dqlite && git apply /tmp/dqlite-antithesis.patch && \
    curl -fsSL -o src/antithesis_instrumentation.h \
      "https://raw.githubusercontent.com/antithesishq/antithesis-sdk-cpp/${ANTITHESIS_CPP_SDK}/antithesis_instrumentation.h"
# COVERAGE=antithesis: Antithesis coverage instrumentation (for runs).
# COVERAGE=llvm: clang source coverage (for the local loop).
RUN cd /src/dqlite && autoreconf -i >/dev/null && \
    if [ "$COVERAGE" = llvm ]; then \
      COV="-fprofile-instr-generate -fcoverage-mapping"; LDCOV="-fprofile-instr-generate"; \
    else \
      COV="-fsanitize-coverage=trace-pc-guard,pc-table"; LDCOV="-Wl,--build-id"; \
    fi && \
    CC=clang CFLAGS="-g" ./configure --prefix=/usr/local --disable-static >/dev/null && \
    make -j"$(nproc)" CFLAGS="-g $COV" LDFLAGS="$LDCOV" libdqlite.la >/dev/null && \
    make install-libLTLIBRARIES install-includeHEADERS install-pkgconfigDATA >/dev/null
# Instrumentation check (antithesis build only).
RUN if [ "$COVERAGE" = antithesis ]; then \
      nm /usr/local/lib/libdqlite.so | grep -qE '[tT] antithesis_load_libvoidstar' && \
      readelf -S /usr/local/lib/libdqlite.so | grep -q __sancov_guards && \
      readelf -S /usr/local/lib/libdqlite.so | grep -q __sancov_pcs && \
      [ "$(readelf -S /usr/local/lib/libdqlite.so | grep -c debug_info)" -gt 0 ] && \
      echo "libdqlite instrumentation: OK"; fi

FROM golang:1-trixie AS go
ARG GO_DQLITE_REPO
ARG GO_DQLITE_COMMIT
ARG COVERAGE=antithesis
RUN apt-get update && apt-get install -y --no-install-recommends \
      libuv1-dev libsqlite3-dev liblz4-dev && rm -rf /var/lib/apt/lists/*
COPY --from=dqlite /usr/local/lib/ /usr/local/lib/
COPY --from=dqlite /usr/local/include/ /usr/local/include/
RUN git clone "$GO_DQLITE_REPO" /src/go-dqlite && \
    git -C /src/go-dqlite checkout -q "$GO_DQLITE_COMMIT"
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@latest
WORKDIR /src/node
COPY node/go.mod node/go.sum ./
RUN go mod download
COPY node/*.go ./
ENV CGO_ENABLED=1 PKG_CONFIG_PATH=/usr/local/lib/pkgconfig
RUN mkdir -p /out /symbols && \
    if [ "$COVERAGE" = llvm ]; then \
      ANTITHESIS_SKIP_COVERAGE=true go build -tags libsqlite3 -toolexec=antithesis-go-toolexec \
        -cover -covermode=atomic -coverpkg=./...,github.com/canonical/go-dqlite/v3/... -o /out/dqnode . ; \
    else \
      go build -tags libsqlite3 -toolexec=antithesis-go-toolexec -o /out/dqnode . && \
      test "$(go tool nm /out/dqnode | grep -c 'voidstarHandler).init_coverage')" -gt 0 && \
      echo "dqnode instrumentation: OK"; \
    fi

FROM golang:1-trixie AS logforward
WORKDIR /src
COPY logforward/ ./
RUN CGO_ENABLED=0 go build -o /out/log-forward .

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      libuv1 libsqlite3-0 liblz4-1 bash ca-certificates curl jq socat sqlite3 procps iproute2 \
      && rm -rf /var/lib/apt/lists/*
COPY --from=dqlite /usr/local/lib/libdqlite.so* /usr/local/lib/
RUN ldconfig
COPY --from=go /out/dqnode /usr/local/bin/dqnode
COPY --from=go /symbols /symbols
COPY --from=dqlite /usr/local/lib/libdqlite.so* /symbols/
COPY --from=logforward /out/log-forward /usr/local/bin/log-forward
COPY logforward/forward-logs /usr/local/bin/forward-logs
RUN mkdir -p /data /clients /logs
ENTRYPOINT ["forward-logs", "dqnode"]
