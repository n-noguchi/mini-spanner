# syntax=docker/dockerfile:1.7

# ---- Build stage ----
FROM golang:1.25-alpine AS builder

WORKDIR /src

# Cache module downloads.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# modernc.org/sqlite is pure Go -> CGO disabled, static binary.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mini-spanner ./cmd/server

# ---- Runtime stage ----
FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app
COPY --from=builder /out/mini-spanner /app/mini-spanner

EXPOSE 9010
VOLUME ["/var/lib/mini-spanner"]

ENTRYPOINT ["/app/mini-spanner"]
CMD ["-addr", ":9010", "-data", "/var/lib/mini-spanner"]
