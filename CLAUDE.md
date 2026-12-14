# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

**cd-snoop** is a Kubernetes-native diagnostics tool that monitors Spinnaker and Argo CD deployments. It discovers pods matching configured selectors across multiple clusters, tails their logs, and ingests diagnostic events with bounded resource usage. The current increment establishes ingestion infrastructure; incident detection and correlation are future work.

## Commands

```sh
make build        # go build -o bin/cd-snoop ./cmd/monitor
make test         # go test ./...
make test-race    # go test -race ./...
make lint         # go vet + gofmt check
make check-config # validate config/cd-snoop.yaml
```

Run a single test or package:
```sh
go test ./internal/watcher -v
go test ./internal/config -run TestLoadStrictDefaults -v
go test -race ./internal/cluster -run TestRegistryLifecycle -v
```

If the build environment restricts file access, set these before building/testing:
```sh
export GOPATH="$PWD/.cache/go"
export GOMODCACHE="$PWD/.cache/go-mod"
export GOCACHE="$PWD/.cache/go-build"
```

## Architecture

Data flows through these layers in order:

**Registry** (`internal/cluster/registry.go`) — loads kubeconfigs from a directory (one file per cluster, named `<canonical-id>.yaml`), builds Kubernetes clients, tracks SHA256 of each file for credential rotation detection.

**Manager** (`internal/watcher/manager.go`) — reconciles the set of running sources against the current registry snapshot. When a cluster is added, removed, or its credentials rotate, the manager starts/stops/restarts the corresponding source.

**Source** (`internal/watcher/source.go`) — for one cluster+selector, runs a pod informer to discover matching pods. For each pod/container pair, starts a **Stream** (bounded by `maxStreams`).

**Stream** (`internal/watcher/stream.go`) — long-lived, reconnecting log stream for one container. Implements deduplication (replay from last seen timestamp-second on reconnect, up to `replayLimit`) and enforces `maxLineBytes`.

**Sink** — consumes `LogRecord`s. Currently just counts them and emits the total every 30s.

**Models** (`internal/models/log.go`) — `LogRecord` (sensitive raw log line, cluster/namespace/pod/container/timestamp) and `DiagnosticEvent` (redacted output for future incident detection). Raw log messages are never written to any logger.

**Config** (`internal/config/config.go`) — strict YAML schema; rejects unknown fields; enforces positive numeric limits. Config is loaded once at startup.

**Entry point**: `cmd/monitor/main.go` — parses `-config` and optional `-check-config` flag, starts registry rescans, then runs the manager + sink loop.

## Configuration Schema

`config/cd-snoop.yaml` has two top-level sections:

```yaml
clusters:
  kubeconfigDirectory: /path/to/kubeconfigs   # one file per cluster
  rescanInterval: 30s
  identities:
    prod-us: [spinnaker-prod, argo-prod]       # canonical-id: [aliases...]

sources:
  - cluster: spinnaker-prod                   # alias or canonical ID
    namespace: spinnaker
    selector: app=clouddriver
    parser: spinnaker                         # "spinnaker" or "argocd"
    containers: []                            # empty = all running containers

watcher:
  maxStreams: 50
  retryMin: 1s
  retryMax: 2m
  replayLimit: 200
  initialTailLines: 100
  maxLineBytes: 65536
```

Kubeconfig files must use embedded credentials (CA, cert/key, or bearer token). External file references and exec plugins are rejected. HTTP endpoints are rejected.

## Key Specs

- `specs/ARCHITECTURE.md` — component design, data contracts, concurrency model
- `specs/DECISIONS.md` — approved implementation choices (reference before making structural changes)
- `specs/IMPLEMENTATION.md` — validation milestones and what is/isn't yet implemented
- `specs/TESTING.md` — test strategy including planned two-cluster KIND integration tests
