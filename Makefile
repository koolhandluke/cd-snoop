IMAGE ?= cd-snoop:dev

.PHONY: build test test-race lint check-config docker-build
build:
	go build -o bin/cd-snoop ./cmd/monitor
test:
	go test ./...
test-race:
	go test -race ./...
lint:
	go vet ./...
	@test -z "$$(gofmt -l cmd internal test/kind/fixture)" || (gofmt -l cmd internal test/kind/fixture; exit 1)
check-config:
	go run ./cmd/monitor -config config/cd-snoop.yaml -check-config
docker-build: controller-image

TOOLS_IMAGE ?= cd-snoop-network-tools:dev
GO_BASE ?= golang:1.27.5-alpine
RUNTIME_BASE ?= alpine:3.23
TOOLS_BASE ?= alpine:3.23
.PHONY: images controller-image tools-image chart-test
images: controller-image tools-image
controller-image:
	docker build --build-arg GO_BASE=$(GO_BASE) --build-arg RUNTIME_BASE=$(RUNTIME_BASE) -t $(IMAGE) .
tools-image:
	docker build --build-arg TOOLS_BASE=$(TOOLS_BASE) -f images/network-tools/Dockerfile -t $(TOOLS_IMAGE) .
chart-test:
	python3 test/chart/validate.py

.PHONY: kind-tools kind-up kind-load-images kind-deploy kind-test kind-down e2e
kind-tools:
	GOBIN="$(CURDIR)/.cache/bin" go install sigs.k8s.io/kind@v0.27.0
kind-up:
	python3 test/kind/suite.py up
kind-load-images:
	python3 test/kind/suite.py load
kind-deploy:
	python3 test/kind/suite.py deploy
kind-test:
	python3 test/kind/suite.py test
kind-down:
	python3 test/kind/suite.py down
e2e:
	python3 test/kind/suite.py e2e
