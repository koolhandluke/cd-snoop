# Development defaults; releases require approved digest-pinned overrides.
ARG GO_BASE=golang:1.27.5-alpine
ARG RUNTIME_BASE=alpine:3.23
FROM ${GO_BASE} AS builder
ARG TARGETOS=linux
ARG TARGETARCH
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags='-s -w' -o /cd-snoop ./cmd/monitor

FROM ${RUNTIME_BASE}
RUN apk --no-cache upgrade && apk --no-cache add ca-certificates \
    && addgroup -g 10001 snoop \
    && adduser -D -u 10001 -G snoop snoop
COPY --from=builder /cd-snoop /usr/local/bin/cd-snoop
USER 10001:10001
ENTRYPOINT ["cd-snoop"]
CMD ["-config", "/etc/cd-snoop/config.yaml"]
