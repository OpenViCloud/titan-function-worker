# The worker is one static binary; the image it runs in is the one the go runtime of OVC Function uses
# (distroless/static-debian13:nonroot, linux/amd64, pinned by digest): CA certificates, time zone data, no shell.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder
WORKDIR /app
# Module manifests first, for layer caching.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /app/function-worker .

FROM --platform=linux/amd64 gcr.io/distroless/static-debian13@sha256:89e00a7e78df216bcbf495e7f43135f03ddbd3e98024a4104731872d6c8cf3c6
COPY --from=builder /app/function-worker /function-worker
USER 65532:65532
ENTRYPOINT ["/function-worker"]
