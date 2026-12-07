FROM golang:1-trixie AS build
ARG COVERAGE=antithesis
RUN go install github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-toolexec@latest
WORKDIR /src
COPY driver/go.mod driver/go.sum ./
RUN go mod download
COPY driver/*.go ./
ENV CGO_ENABLED=1
RUN mkdir -p /out /symbols && \
    if [ "$COVERAGE" = llvm ]; then \
      ANTITHESIS_SKIP_COVERAGE=true go build -toolexec=antithesis-go-toolexec -cover -covermode=atomic -coverpkg=./... -o /out/driver . ; \
    else \
      go build -toolexec=antithesis-go-toolexec -o /out/driver . && \
      test "$(go tool nm /out/driver | grep -c 'voidstarHandler).init_coverage')" -gt 0 && \
      echo "driver instrumentation: OK"; \
    fi

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl jq socat procps && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/driver /usr/local/bin/driver
COPY --from=build /symbols /symbols
COPY driver/first_start_workload driver/serial_driver_wait /opt/antithesis/test/v1/main/
RUN chmod 755 /opt/antithesis/test/v1/main/*
CMD ["/usr/local/bin/driver"]
