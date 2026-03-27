# syntax=docker/dockerfile:1

# ─── Stage 1: Build ───────────────────────────────────────────────────────────
FROM golang:1.21-alpine AS builder

# Install build dependencies
RUN apk --no-cache add git ca-certificates

WORKDIR /app

# Cache dependency downloads
COPY go.mod go.sum ./
RUN go mod download

# Copy source and build
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags="-s -w -extldflags '-static'" \
    -o /app/streaming-platform \
    ./cmd/server

# ─── Stage 2: Runtime ─────────────────────────────────────────────────────────
FROM scratch

# Copy CA certificates for HTTPS (if making outbound requests)
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

# Copy the statically linked binary
COPY --from=builder /app/streaming-platform /streaming-platform

# Copy default configuration
COPY --from=builder /app/configs/config.yaml /configs/config.yaml

# Copy web assets (frontend dashboard)
COPY --from=builder /app/web /web

# Expose the HTTP port
EXPOSE 8080

# Health check using the /health endpoint
HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/streaming-platform", "--health-check"] || exit 1

# Run as non-root (uid 65534 = nobody in scratch)
USER 65534:65534

ENTRYPOINT ["/streaming-platform"]
