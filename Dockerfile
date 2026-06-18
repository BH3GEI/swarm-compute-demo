FROM golang:1.26 AS builder

WORKDIR /app
COPY go.mod ./
COPY cmd ./cmd
COPY worker ./worker
COPY sample ./sample
COPY web ./web

RUN mkdir -p /app/web/dist \
  && cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" /app/web/dist/wasm_exec.js \
  && GOOS=js GOARCH=wasm go build -o /app/web/dist/worker.wasm ./worker \
  && go build -o /app/master ./cmd/master

FROM debian:bookworm-slim

WORKDIR /app
COPY --from=builder /app/master /app/master
COPY --from=builder /app/web /app/web
COPY --from=builder /app/sample /app/sample

ENV SWARM_COMPUTE_ADDR=0.0.0.0:8080
EXPOSE 8080

CMD ["/app/master"]
