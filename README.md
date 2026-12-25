# CD Snoop

Kubernetes-native diagnostics for Spinnaker and Argo CD. The finalized product specification is in [specs/PRD.md](specs/PRD.md).

## Current implementation

The current implementation includes the Go project foundation, strict operational YAML configuration, multi-cluster kubeconfig registry, generic Kubernetes log ingestion, both platform adapters and shared YAML pattern matching. It discovers selected pods through informers, manages per-container streams, reconnects with bounded backoff and replays from timestamps with bounded deduplication.

**The command ingests logs, assembles multiline messages, applies configured patterns, and counts matched observations and updates. It now creates in-memory incidents and schedules investigations. The runtime now executes read-only API, network and Rancher checks, retaining partial results when coverage is unavailable.** Spinnaker and Argo CD use the same normalized event contract and matching engine. Raw source logs are not printed. Terminal incident snapshots now publish bounded, redacted evidence as JSON lines on stdout; application lifecycle messages stay on stderr. JSON reporting, optional Slack, Prometheus, two Dockerfiles and Helm are implemented. Both images build successfully and all 22 KIND acceptance scenarios now pass locally. The updated remote workflows await a push.

## Local validation

Use Go 1.27.5 or newer. The initial Kubernetes dependency version matches the reviewed operator (client-go v0.31.0); this is a compatibility baseline, not a claim of current production dependency approval. The local module name is `cd-snoop` until the intended remote is confirmed.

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

Copy `config/cd-snoop.yaml` into an operational ConfigMap later, or use it locally with an adjusted kubeconfig directory. The strict schema supports `clusters`, `sources`, `watcher`, `controller`, `parsing`, `diagnostics`, `reporting`, and either inline `rules` or `rulesFile`. Reporting settings are supported under `reporting`; unknown settings are rejected rather than silently ignored.

Mount one self-contained kubeconfig per cluster as a Secret. Supported filenames are `<canonical-id>.yaml`, `.yml` or `.conf`. Each file's selected current context identifies its endpoint; the filename identifies the canonical cluster. Configure account names, Argo destination URLs and Rancher IDs as explicit aliases under `clusters.identities`. Aliases must be globally unambiguous. Secret projection symlinks are supported; hidden Kubernetes projection entries are ignored.

Only HTTPS endpoints are accepted. Use embedded CA, certificate/key or bearer-token credentials. Credential exec plugins, auth-provider plugins, external token/certificate/CA files and kubeconfig proxy-url are deliberately rejected. This makes the file content hash capture credential rotation and avoids arbitrary plugin execution. Integrations needing cloud exec authentication require an explicitly designed extension; they are not silently enabled.

`independentAccess: true` is an operator assertion. Known Rancher proxy paths are rejected for such entries, but that flag alone cannot establish actual network independence. Direct access must genuinely bypass Rancher before diagnostic coverage can be claimed.

```sh
./bin/cd-snoop -config config/cd-snoop.yaml -check-config
./bin/cd-snoop -config config/cd-snoop.yaml
```

Grant source credentials namespace-scoped `get/list/watch` on pods and `get` on pods/log. Diagnostic credentials additionally need `create` on pods/exec in the isolated collector namespace, namespace-scoped read access for component evidence, and non-resource `get` for `/version`, `/readyz`, `/openapi/v2` and `/openapi/v3`. No elevated node permissions are requested. Kubernetes RBAC cannot restrict exec to particular commands; isolate credentials and namespaces accordingly. No pipeline or application changes are required. Ensure all configured cluster APIs are reachable from the running command. Operational config changes require a restart; credential files are rescanned periodically.

## Lifecycle and limits

- Registry rescans atomically validate all files before replacing clients. A failed scan keeps the previous snapshot, including any now-stale credentials; fix the file to resume updates. An empty valid directory removes all entries. Newly added clusters start matching configured sources; rotations cancel and replace affected watchers.
- Sources missing from the registry are retried when they appear. Pod discovery failures retry independently per source. An inaccessible source does not block another cluster.
- `watcher.maxStreams` limits active streams **per source**. `containers` optionally narrows ingestion; otherwise all currently running regular containers are selected. Completed/terminating pods and init containers are excluded in this increment. Excess pods wait for capacity; there is no fairness guarantee. Account for the number of configured sources when setting limits.
- Initial attachment reads a bounded tail (100 lines by default). Reconnect uses a second-aligned timestamp and multiplicity-aware line hashes to avoid suppressing legitimate identical records. Replay memory holds at most `replayLimit` distinct lines in the current timestamp second. Overflow emits a warning and may duplicate uncached lines on reconnect. Oversized or malformed timestamp lines are discarded with safe warnings so they cannot poison every reconnect.
- Replay is best effort, not exactly-once delivery. It assumes ordered Kubernetes timestamps and sufficient kubelet log retention. Cursors are local to a pod/container/restart stream; source restarts and credential rotation reset them. Multiline assembly is implemented downstream; durable replay is not implemented.
- Cancellation closes log readers and waits for informer/stream shutdown. Shutdown and error logs omit raw content and transport errors, which can include sensitive URLs. Do not add raw `LogRecord.Message` logging to consumers.
- Current runtime status is aggregate ingestion counts and safe lifecycle warnings, not a full metrics or cluster-health service.

## Provenance and next increment

Reviewed local reference: `k8s-deploy-monitor-operator` at revision `924684d5330dfeb26df7092fe542dc9f1adf9586`. Adapted design patterns, not a dependency or wholesale code copy: kubeconfig file hashes, client factory seam, registry snapshots, informer ordering, source lifecycle reconciliation and retry. Rollout hashing, debounce, cancellation-on-superseding-event and persistence were excluded.

See [specs/IMPLEMENTATION.md](specs/IMPLEMENTATION.md) for actual validation and pending milestones. The complete two-cluster acceptance suite is implemented and passed locally; production preparation and remote CI execution remain. No repository was initialized, remote configured, commit created, code pushed or visibility changed.


## Known-pattern control file

Edit `config/rules.yaml` to add or tune a known error for either platform. `config/cd-snoop.yaml` selects it with `rulesFile: rules.yaml`; relative paths are resolved against the main configuration file. Mount both files from the operational ConfigMap. Credentials still belong in Secrets. Restart the controller to apply changes; live rule reload is not implemented. Inline `rules` and `rulesFile` are mutually exclusive. With no rules configured, ingestion continues without matched observations.

```yaml
rules:
  - name: openapi-connectivity
    matchAll: ["/openapi/"]
    matchAny: ["connection reset", "unexpected EOF", "timeout"]
    category: network-connectivity
    workflow: cluster-connectivity
```

Patterns are case-insensitive **literal substrings**, not regex or shell commands. Every `matchAll` entry must match; if `matchAny` is present, at least one entry must match too. At least one nonblank pattern, unique rule name, category and workflow are required. Matching uses sanitized assembled message text plus an explicitly supplied sanitized endpoint. All matching rules emit observations, each with its own ID; they are not prioritized. `workflow` is metadata for the future runbook dispatcher, not executable code. Keep endpoint/component context in patterns to avoid generic application-timeout false positives; patterns are not an automatic root-cause classifier.

Both adapters support JSON string fields, logfmt (including escaped quoted messages), timestamp/level text and recognizable Java/Go stack continuations. Known fields include `msg`/`message`, `error`/`exception`/`stack_trace`, `level`, `account`/`accountName`/`cluster`, `server`/`endpoint`, `application` and execution IDs. Clouddriver's prose `for account NAME:` is also recognized. Source timestamps come from Kubernetes, not an untrusted embedded application timestamp. Missing identity remains unresolved; explicit aliases and known API-path base endpoints are resolved through the registry. Conflicting alias/endpoint identities remain unknown. A URL is metadata, never authorization to probe it.

Multiline state is isolated by source, platform, cluster, namespace, pod UID, container and restart stream ID. Recognized continuation lines enrich the preceding message; a fresh JSON/logfmt/header message finalizes it. Limits default to 1,000 pending streams, 64 KiB, 64 lines and 2 seconds idle per message, configurable under `parsing`. Idle timeout, a new header, stream-capacity eviction or shutdown finalizes evidence. Capacity eviction and truncation produce safe warnings. An idle timeout separates later orphan continuations; it does not claim the missing trace was recovered.

The **first rule match emits immediately**. Later matching continuations emit `Update: true` with the same ID, as does finalization. Consumers must enrich the same observation rather than starting new investigations for these updates. `Final` means assembly ended, not incident resolution. This allows leading-edge triggering without waiting for a complete stack trace. Incident correlation now consumes these observations.

Redaction covers recognized credential assignments, Authorization/Bearer/Basic values, JWTs, PEM material within a message, and URL userinfo/query/fragment. It is best effort and cannot identify arbitrary unlabeled secrets. Source selection and future evidence publication still require care. Evidence is retained internally and bounded; current runtime logs contain only aggregate counters and lifecycle labels.

Parser tests use synthetic representative fixtures, including source-informed fields from the local Argo CD and Clouddriver repositories. These are not captured production logs, and no live-platform compatibility is claimed. The source repositories were read only; their services were not started or modified.


## Incident correlation and scheduling

A single platform can run independently. The first matched observation immediately enters a bounded queue; up to `controller.workers` investigations run concurrently. No timer waits for errors to stop. Additional observations enrich the same incident, and multiline updates replace the same observation without increasing its count or scheduling a second run.

Correlation uses canonical target, source cluster/connection mode/normalized endpoint path, error category and workflow. Including workflow avoids silently skipping a different runbook. Known API resource suffixes are removed so OpenAPI v2/v3 share a connection path, while Rancher cluster-proxy prefixes stay distinct. Unknown targets/paths use conservative source identity rather than merging unrelated workloads.

The correlation window is fixed from the first arrival, not extended by repeated failures. Queued or active work continues aggregating even beyond that window. After completion, errors within the original window still enrich the incident; after the window, a new observation creates a new incident. Same-ID multiline updates continue enriching their original retained incident regardless of window. Updates to expired/rejected observations cannot create investigations.

`controller` settings (all positive) include:

```yaml
controller:
  workers: 10
  queueSize: 1000
  investigationTimeout: 60s
  correlationWindow: 60s
  incidentRetention: 30m
  maxIncidents: 1000
  maxObservations: 128
  maxEvidenceBytes: 65536
```

Memory is bounded by retained incidents, observations, checks and per-field evidence sizes; tune these limits together with container memory. Reaching a queue/incident/evidence limit explicitly rejects admission and increments the runtime rejection counter. Rejections are not silently retried. Previously admitted work remains intact. Completed/partial/cancelled incidents expire from completion time; active and queued incidents do not expire. Restart loses all incident history and deduplication state.

The scheduler exposes copied incident snapshots containing source observations, counts, state and partial check results for future reporting. Runtime output includes bounded redacted JSON incident snapshots, counters and lifecycle messages. It does not claim root causes or successful diagnostics. Its investigator now runs the deterministic diagnostic catalog described below; unavailable collectors, credentials or permissions produce partial coverage.

Investigators and individual checks must honor context cancellation. `RunCheck` supplies per-check deadlines within the overall investigation deadline. A timed-out cooperative investigator returns partial evidence and releases its worker. Panic failures are contained without retaining panic text. No detached goroutines are used to fake cancellation: a check that ignores context will hold its worker and delay shutdown. Shutdown stops ingestion, flushes multiline evidence, cancels investigations and marks remaining queued incidents cancelled.


## Diagnostic checks and runbooks

The scheduler now invokes `internal/diagnostic.Runner` for `cluster-connectivity`, `rancher-connectivity` and `network-connectivity`. Unknown workflow names are unsupported, not executable code. Incident observations select a **canonical configured target**. The executor never probes an arbitrary URL from a log: observed endpoints must match a configured direct or Rancher-proxy base, and actual requests use only kubeconfig endpoints and fixed catalog paths. Unresolved targets and rejected endpoints produce coverage gaps without network execution.

| Checks | Location and behavior |
|---|---|
| DNS, TCP, TLS | Controller to configured independent target; lookup, connect/close, CA-verified handshake |
| `/version`, `/readyz`, `/openapi/v2`, `/openapi/v3` | Controller, authenticated with target kubeconfig; captures status, bytes and timing, discards response body |
| Rancher `/ping`, `/v3/clusters/ID` | Controller, same trusted origin as explicit proxy kubeconfig |
| Proxied `/version`, `/openapi/v2`, `/openapi/v3` | Controller through configured Rancher proxy prefix |
| Server/agent pod evidence | Samples one component pod, phase/readiness/restarts and bounded current logs from each configured namespace/selector |
| `dig`, `curl`, `openssl`, `ss`, `ip`, `mtr` | Pre-deployed ready collector pods in source and target clusters; exact location recorded |
| `nstat` | Two samples 250ms apart on the same collector pod/UID; records counter deltas, detects reset/missing counters |

The controller and collector vantage points are explicitly distinct. Collector commands use argument arrays through real client-go SPDY pods/exec, never a shell. Only the catalog above is permitted. Ready collectors are selected by configured namespace, selector and container. No pods, Jobs, ephemeral containers or node agents are created by an investigation. Source and target can be the same cluster; that location is checked once.

`diagnostics.commandTimeout` bounds each check, `checkWorkers` bounds per-investigation concurrency (default 4, maximum 16), and the scheduler's timeout bounds the whole investigation. Evidence includes start/end/duration, source cluster/namespace/pod/UID/node/container, perspective, stdout/stderr, exit code, HTTP status, bytes and available network timings. Output caps and response caps are independent; check snapshots are also constrained by controller evidence limits. Missing tools/permissions, denied API access, truncated evidence and cancellation are reported explicitly. TLS verification-disabled configs are not accepted for authenticated HTTP or TLS probes. Redirects are not followed. HTTP bodies are never retained.

Collector curl is deliberately **unauthenticated**: kubeconfig tokens are never put in exec arguments or copied into collectors. It probes `/version` with timing/size output; 401/403 means restricted coverage, not proof of a network outage. Collectors need a valid system trust store for the target CA; openssl and curl do not bypass certificate verification. Authenticated API checks run from the controller using the kubeconfig's CA and client identity. Reused HTTP connections or literal IP hosts may have no DNS/TLS phase sample; zero timing does not prove a phase ran instantaneously.

Configure `independentAccess: true` only for a kubeconfig that genuinely bypasses Rancher. For Rancher, add a separate proxy kubeconfig (e.g. `target-via-rancher.yaml`) whose server is exactly `https://RANCHER/k8s/clusters/c-example`. Set its topology under `diagnostics.rancher.target` as shown in the sample YAML. That proxy credential must authorize the requested Rancher management endpoints as well as proxied API access; otherwise management evidence is unavailable. Collector and component credentials must be reachable independently where proxy/tunnel failure is being diagnosed. No diagnostic credentials belong in ConfigMaps.

Classifications remain evidence-based suspicions: proxy/tunnel, downstream/shared path, Rancher/upstream path, response-transfer/proxy/schema issue, or inconclusive. Later healthy probes yield transient-or-inconclusive evidence, never a claim that the original incident is resolved. Pod TCP counters describe that collector's namespace, not the failing application's flow. Component logs are bounded samples, not complete tunnel history. ENA/host collectors, conntrack, tracepath and historical packet capture remain deferred according to the PRD.

This increment implements the execution code and synthetic HTTP/transport tests. Successful pods/exec and the two-cluster fault suite have now been validated in KIND; real-platform and production validation remain separate. The image definitions, collector Helm deployment, JSON/Slack reporters and Prometheus endpoint are now delivered below; live collector exec and the complete KIND matrix have since passed locally.


## Reporting and metrics

JSON output is enabled by default. Each JSON line has `schemaVersion: 1`, a random per-process `sessionID`, `type: incident-report`, `incident`, and a `truncated` flag. Use sessionID plus incident.ID to identify an incident across controller restarts. Nested incident/check fields currently use their Go names (e.g. `ID`, `State`, `Result.Checks`); durations are nanoseconds. A terminal incident emits after investigation completion/cancellation. Later retained observations emit an updated snapshot with the same identity. No report claims that partial or healthy diagnostic evidence resolved the original incident.

Publication repeats redaction and bounds string/collection sizes before queueing. Reports are limited to `reporting.maxReportBytes`; an oversized report falls back to a valid JSON summary with `truncated: true`. JSON and Slack each have an independent `reporting.queueSize` bounded queue, so Slack cannot stall diagnostic workers or JSON delivery. Queue overflow increments a destination-specific dropped counter; delivery errors increment failure counters. Shutdown drains with a bounded deadline. Reporting is best effort, with no durable outbox or exactly-once guarantee.

Slack is disabled by default. To enable, set `reporting.slack.enabled: true` and `webhookFile` to a Secret-mounted HTTPS webhook file. No webhook URL belongs in YAML, Helm values or source control. Slack receives a short escaped summary, without raw log/command evidence. Delivery has at most three attempts within `deliveryTimeout`; transport errors, 429 and 5xx are retried with bounded backoff. Redirects are refused. Tests use a substituted HTTP transport and never send real Slack messages.

Prometheus is enabled by default at `127.0.0.1:9090` locally. The chart binds it at `0.0.0.0:9090` behind a ClusterIP Service. `/healthz` and `/readyz` check process readiness, not universal health of every remote cluster. Set `reporting.prometheus.enabled: false` to disable the HTTP endpoint. Metrics use finite labels only: records/events/updates/rejections, active/error log streams, retained incident states, queue depth, investigations started/completed, and report sent/failed/dropped counts by destination. Incident IDs, cluster URLs and credentials are never labels.

## Two internally built images

Exactly two product images are defined:

- `Dockerfile` (also linked from `images/controller/Dockerfile`): static Go controller on a minimal CA-enabled Alpine runtime, user 10001.
- `images/network-tools/Dockerfile`: maintained tools image with tool smoke checks, user 10001, sleeping while available for Kubernetes exec. It does not consume Netshoot.

```sh
make images IMAGE=cd-snoop:dev TOOLS_IMAGE=cd-snoop-network-tools:dev
```

`docker-build` remains a backwards-compatible controller-only alias. Development defaults use upstream `golang:1.27.5-alpine` and `alpine:3.23`. Override `GO_BASE`, `RUNTIME_BASE`, and `TOOLS_BASE` with approved internal digest-pinned references. The runtime/tools bases must be Alpine-compatible; package mirror configuration is inherited from the chosen bases. No internal references were supplied for this increment. `.dockerignore` excludes caches, Git history and common credential files, and the controller copies only module/code directories.

The image runs without root or elevated capabilities. Restricted collector security may prevent mtr/raw-socket/host tools; those checks report coverage gaps rather than silently requesting more privileges. The image includes future tools; the execution catalog still controls which can be invoked.

Docker is required to build/smoke-test these images. It was unavailable during the initial packaging increment. Docker Desktop was subsequently available, both images built successfully on Linux arm64, tool smoke checks ran, and the full KIND suite passed. CI now builds both images, checks the non-root user and binaries, generates SBOMs and scans for fixable HIGH/CRITICAL vulnerabilities.

## Helm installations

`chart/cd-snoop` supports `mode=controller`, `collector`, or `combined`. Controller installs require at least one source and an existing kubeconfig Secret. Choose the one active CD platform; running both is optional. Use the sample values in `test/chart/controller-values.yaml` as a development starting point and adapt cluster IDs and credentials.

```sh
# Controller plus local collector, using existing mounted kubeconfigs.
helm upgrade --install cd-snoop chart/cd-snoop -n cd-snoop --create-namespace \
  -f my-values.yaml --set mode=combined

# Collector only on a target cluster; no controller config/credentials are mounted.
helm upgrade --install target-tools chart/cd-snoop -n cd-snoop --create-namespace \
  --kube-context TARGET_CONTEXT --set mode=collector

make chart-test
helm package chart/cd-snoop --destination .cache/chart
```

Images support explicit digests. Set `requireImageDigests=true` in production; both relevant digest values are then required. `imagePullSecrets` supports a private registry. Both pod types run non-root with read-only root filesystems, dropped capabilities and bounded temporary volumes. Controller replicas stay at one and use Recreate rollout to avoid concurrent in-memory incident stores. The original controller selector is preserved for upgrades, and collector labels cannot match it. Existing root image/repository/tag/kubeconfigs values remain supported.

The chart renders strict runtime YAML from values and mounts existing Secrets for kubeconfigs and optional Slack. For Slack use `reporting.slack.enabled=true`, `slackSecret.name` and optional `slackSecret.key`; the mounted file path is fixed. Changing a ConfigMap changes the pod checksum and restarts the controller. Rotated Secret kubeconfigs are picked up by registry rescans; rotating the Slack file requires restart.

RBAC is namespace-scoped by default: configure `rbac.sourceNamespaces` and `evidenceNamespaces` for logs; the diagnostic Role permits pod discovery and exec only in the collector namespace. The chart does not create namespaces other than the Helm release namespace. Optional `rbac.apiProbes=true` creates the explicit non-resource API ClusterRole. For remote collectors set `rbac.subjects` to the actual identity in that cluster's kubeconfig. Default controller-SA bindings do not magically grant remote mounted credentials access. No Secret-read or wildcard resource permissions are granted. Service account tokens are not auto-mounted because registry kubeconfigs supply credentials. No RBAC can enforce a pods/exec command allowlist; keep collector namespaces isolated.

## Existing GitHub Actions extended

Your existing CI and integration runs were green when inspected. This increment extends those workflows rather than creating a competing pipeline:

- `ci.yaml`: race/build/lint/config checks, all Helm modes, both image builds/smoke tests, SBOM artifacts and vulnerability scan.
- `integration.yaml`: retains the two KIND clusters, installs combined and collector-only modes, uses the tools image as the simulated log source, and asserts JSON evidence from authenticated API probes **and successful real collector exec**. Cleanup runs even on failure. The subsequent KIND increment replaces that smoke-only job with the complete E2E-01–22 harness.
- `release.yaml`: builds/scans both images, publishes the inspected images to the existing GHCR repository paths, signs their digests with GitHub OIDC/Sigstore and attaches SBOM attestations. Repository variables `GO_BASE`, `RUNTIME_BASE` and `TOOLS_BASE` must provide approved `@sha256:...` references before tag publishing can proceed. No credentials are needed for development defaults; release approval/pinning remains deployment setup. Package visibility is not changed by these workflows.

The updated workflows passed local actionlint, but have not run remotely: no commit or push was made. The image/KIND checks now pass locally on Docker Desktop; remote AMD64 execution awaits the next GitHub Actions run. The release currently builds the runner's Linux amd64 architecture; other architectures can use BuildKit but require their own validation before approval.


## Complete two-cluster acceptance suite

The existing Integration Tests workflow now runs the same `make e2e` lifecycle as local development: create two owned KIND clusters, build/load the two product images, deploy via Helm, run E2E-01–22 with isolated faults, collect redacted artifacts/JUnit, and clean up. No Minikube workloads or current kubecontext are used.

```sh
make kind-tools
make e2e
```

See [test/kind/README.md](test/kind/README.md) for prerequisites, phased commands, scenario assertions, fault settings and safe debugging controls. Actual packet drops (5% and 10%), 500ms latency with 100ms jitter, a bandwidth cap, TCP resets, 502/504, slow/partial responses and a 15-second outage are covered. Kernel faults apply only to a dedicated fixture pod's network namespace and TLS reply port. The production collector security context is unchanged; no host/control-plane network interface is impaired.

Latest completed local run: `1216030453-0095d9`, **22/22 passed**, JUnit failures 0, scenario runtime 407.1 seconds plus setup/build/cleanup. The run used Docker Desktop/Linux arm64, KIND v0.27.0 and Kubernetes v1.32.2. Sanitized evidence is under `.cache/kind/artifacts/1216030453-0095d9/`. Both owned clusters and generated private credentials were verified removed; the current kubecontext stayed `orbstack` and the Minikube container remained present.

Real Spinnaker/Argo/Rancher installations and AWS diagnostics remain separate validation profiles. The test fixtures simulate CD logs and Rancher paths while forwarding to real Kubernetes APIs. Remote CI, vulnerability scans, signing and approved release bases are not implied by a local KIND pass. No changes were committed or pushed.
