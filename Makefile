.PHONY: build test test-race lint check-config
build:
	go build -o bin/cd-snoop ./cmd/monitor
test:
	go test ./...
test-race:
	go test -race ./...
lint:
	go vet ./...
	@test -z "$$(gofmt -l cmd internal)" || (gofmt -l cmd internal; exit 1)
check-config:
	go run ./cmd/monitor -config config/cd-snoop.yaml -check-config
