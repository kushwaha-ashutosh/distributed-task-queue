# ── Stage 1: build frontend ─────────────────────────────────────────
FROM node:20-alpine AS frontend
WORKDIR /ui
COPY frontend/package*.json ./
RUN npm ci
COPY frontend/ .
RUN npm run build        # → /ui/dist

# ── Stage 2: build Go binaries ──────────────────────────────────────
FROM golang:1.25-alpine AS gobuilder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /dtq-server ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build -o /dtq ./cmd/dtq

# ── Stage 3: minimal runtime ────────────────────────────────────────
FROM alpine:3.20
RUN apk --no-cache add ca-certificates
COPY --from=gobuilder /dtq-server /usr/local/bin/dtq-server
COPY --from=gobuilder /dtq        /usr/local/bin/dtq
COPY --from=frontend  /ui/dist    /app/dist
EXPOSE 50051 9090
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s \
  CMD wget -qO- http://localhost:9090/healthz || exit 1
ENTRYPOINT ["dtq-server"]
