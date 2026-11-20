# Stage 1: Build
FROM golang:1.23-alpine AS builder

WORKDIR /app

ENV GOWORK=off

# Copy dependent proto and platform modules alongside service code
COPY pkg/ ./pkg/
COPY proto/ ./proto/
COPY services/notification/ ./services/notification/

WORKDIR /app/services/notification
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /app/bin/notification .

# Stage 2: Runtime
FROM alpine:3.20

# Use Alpine rather than scratch to retain a lightweight debugging shell
RUN apk add --no-cache ca-certificates tzdata \
    && adduser -D -u 10001 -s /bin/sh appuser

WORKDIR /app
COPY --from=builder /app/bin/notification /app/notification

USER appuser

EXPOSE 50052 8080

HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=3 \
    CMD wget --no-verbose --tries=1 --spider http://localhost:8080/readyz || exit 1

ENTRYPOINT ["/app/notification"]
