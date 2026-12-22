# Build stage
FROM golang:1.25-alpine AS builder

WORKDIR /build

# Copy go mod files first for better caching
COPY go.mod go.sum ./
RUN go mod download

# Copy source and build
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o prismrelay .

# Runtime stage
FROM alpine:3.19

# Install ca-certificates for HTTPS
RUN apk --no-cache add ca-certificates

# Create non-root user
RUN adduser -D -u 1000 prismrelay

# Create data directories
RUN mkdir -p /data/logs /data/state && chown -R prismrelay:prismrelay /data

WORKDIR /app
COPY --from=builder /build/prismrelay .

USER prismrelay

# Default to env var config; override with -config for file-based config
ENTRYPOINT ["./prismrelay"]
