# Multi-stage build for LLM Gateway
FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/compctl ./cmd/compctl

FROM alpine:3.20
RUN addgroup -S llmgw && adduser -S -G llmgw llmgw && apk add --no-cache ca-certificates bubblewrap util-linux
USER llmgw:llmgw
WORKDIR /app
COPY --from=builder /out/gateway /usr/local/bin/gateway
COPY --from=builder /out/compctl /usr/local/bin/compctl
COPY configs/ /app/configs/
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/gateway"]
CMD ["-addr", "0.0.0.0:8080", "-config", "/app/configs/m1-local.json", "-mode", "all", "-mock-upstream=false"]
