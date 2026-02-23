# Build stage
FROM golang:1.22-alpine AS builder

WORKDIR /app

# Install build dependencies
RUN apk add --no-cache git make

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build binaries
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/dqueue ./cmd/dqueue
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/dqueue-worker ./cmd/dqueue-worker
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/dqueue-cli ./cmd/dqueue-cli

# Runtime stage
FROM alpine:3.19

WORKDIR /app

# Install runtime dependencies
RUN apk add --no-cache ca-certificates tzdata

# Copy binaries
COPY --from=builder /app/bin/dqueue /usr/local/bin/
COPY --from=builder /app/bin/dqueue-worker /usr/local/bin/
COPY --from=builder /app/bin/dqueue-cli /usr/local/bin/

# Create data directory
RUN mkdir -p /data

# Expose ports
EXPOSE 8080 9090

# Default command
ENTRYPOINT ["dqueue"]
