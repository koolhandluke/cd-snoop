# CD Snoop

Kubernetes-native diagnostics for Spinnaker and Argo CD. The finalized product specification is in [specs/PRD.md](specs/PRD.md).

## Current implementation

This first increment implements the Go project foundation, strict operational YAML configuration, multi-cluster kubeconfig registry and generic Kubernetes log ingestion. It discovers selected pods through informers, manages per-container streams, reconnects with bounded backoff and replays from timestamps with bounded deduplication.

**The command currently counts ingested records. It does not detect incidents or investigate failures.** Both platform source configurations are supported equally, but parser labels are metadata until the platform adapters and contextual matcher are implemented. Raw log content is never printed by the command. Multiline assembly, redacted diagnostic events, runbooks, images, Helm and two-cluster KIND tests remain pending.

## Local validation

Use Go 1.25.6 or newer. The initial Kubernetes dependency version matches the reviewed operator (client-go v0.31.0); this is a compatibility baseline, not a claim of current production dependency approval. The local module name is `cd-snoop` until the intended remote is confirmed.

```sh
make build
make test
make test-race
make lint
make check-config
```

`make lint` runs go vet and checks gofmt. Unit and transport integration tests require no Kubernetes cluster, CD platform or credentials. For restricted file access, direct Go's caches into the ignored project directory:

```sh
export GOPATH="$PWD/.cache/go"
export GOMODCACHE="$PWD/.cache/go-mod"
export GOCACHE="$PWD/.cache/go-build"
```

## Run log ingestion

Copy `config/cd-snoop.yaml` into an operational ConfigMap later, or use it locally with an adjusted kubeconfig directory. The current strict schema supports `clusters`, `sources`, `watcher` and `controller`. Diagnostic/rule/reporter settings from the full PRD will be added with those modules; unknown settings are rejected rather than silently ignored.

Mount one self-contained kubeconfig per cluster as a Secret. Supported filenames are `<canonical-id>.yaml`, `.yml` or `.conf`. Each file's selected current context identifies its endpoint; the filename identifies the canonical cluster. Configure account names, Argo destination URLs and Rancher IDs as explicit aliases under `clusters.identities`. Aliases must be globally unambiguous. Secret projection symlinks are supported; hidden Kubernetes projection entries are ignored.

Only HTTPS endpoints are accepted. Use embedded CA, certificate/key or bearer-token credentials. Credential exec plugins, auth-provider plugins, external token/certificate/CA files and kubeconfig proxy-url are deliberately rejected. This makes the file content hash capture credential rotation and avoids arbitrary plugin execution. Integrations needing cloud exec authentication require an explicitly designed extension; they are not silently enabled.

`independentAccess: true` is an operator assertion. Known Rancher proxy paths are rejected for such entries, but that flag alone cannot establish actual network independence. Direct access must genuinely bypass Rancher before diagnostic coverage can be claimed.

```sh
./bin/cd-snoop -config config/cd-snoop.yaml -check-config
./bin/cd-snoop -config config/cd-snoop.yaml
```

Grant source credentials namespace-scoped `get/list/watch` on pods and `get` on pods/log. No exec or elevated permissions are used by this increment. No pipeline or application changes are required. Ensure all configured cluster APIs are reachable from the running command. Operational config changes require a restart; credential files are rescanned periodically.

## Lifecycle and limits

- Registry rescans atomically validate all files before replacing clients. A failed scan keeps the previous snapshot, including any now-stale credentials; fix the file to resume updates. An empty valid directory removes all entries. Newly added clusters start matching configured sources; rotations cancel and replace affected watchers.
- Sources missing from the registry are retried when they appear. Pod discovery failures retry independently per source. An inaccessible source does not block another cluster.
- `watcher.maxStreams` limits active streams **per source**. `containers` optionally narrows ingestion; otherwise all currently running regular containers are selected. Completed/terminating pods and init containers are excluded in this increment. Excess pods wait for capacity; there is no fairness guarantee. Account for the number of configured sources when setting limits.
- Initial attachment reads a bounded tail (100 lines by default). Reconnect uses a second-aligned timestamp and multiplicity-aware line hashes to avoid suppressing legitimate identical records. Replay memory holds at most `replayLimit` distinct lines in the current timestamp second. Overflow emits a warning and may duplicate uncached lines on reconnect. Oversized or malformed timestamp lines are discarded with safe warnings so they cannot poison every reconnect.
- Replay is best effort, not exactly-once delivery. It assumes ordered Kubernetes timestamps and sufficient kubelet log retention. Cursors are local to a pod/container/restart stream; source restarts and credential rotation reset them. Multiline correlation and durable replay are not implemented.
- Cancellation closes log readers and waits for informer/stream shutdown. Shutdown and error logs omit raw content and transport errors, which can include sensitive URLs. Do not add raw `LogRecord.Message` logging to consumers.
- Current runtime status is aggregate ingestion counts and safe lifecycle warnings, not a full metrics or cluster-health service.

## Provenance and next increment

Reviewed local reference: `k8s-deploy-monitor-operator` at revision `924684d5330dfeb26df7092fe542dc9f1adf9586`. Adapted design patterns, not a dependency or wholesale code copy: kubeconfig file hashes, client factory seam, registry snapshots, informer ordering, source lifecycle reconciliation and retry. Rollout hashing, debounce, cancellation-on-superseding-event and persistence were excluded.

See [specs/IMPLEMENTATION.md](specs/IMPLEMENTATION.md) for actual validation and pending milestones. Start the next increment with both platform parsers, multiline assembly and contextual matching, followed by leading-edge incident correlation. No repository was initialized, remote configured, commit created, code pushed or visibility changed.
