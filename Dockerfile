FROM golang:1.25-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /cd-snoop ./cmd/monitor

FROM alpine:3.20
RUN apk --no-cache add ca-certificates
COPY --from=builder /cd-snoop /usr/local/bin/cd-snoop
ENTRYPOINT ["cd-snoop", "-config", "/etc/cd-snoop/config.yaml"]
