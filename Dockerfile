FROM golang:1.25-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /dtq-server ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build -o /dtq ./cmd/dtq

FROM alpine:3.20
RUN apk --no-cache add ca-certificates
COPY --from=builder /dtq-server /usr/local/bin/dtq-server
COPY --from=builder /dtq        /usr/local/bin/dtq
EXPOSE 50051 9090
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s \
  CMD wget -qO- http://localhost:9090/healthz || exit 1
ENTRYPOINT ["dtq-server"]
