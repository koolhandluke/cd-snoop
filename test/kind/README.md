# Two-cluster KIND acceptance

The existing Integration Tests workflow runs `make e2e`, using the same harness as local development. It creates two uniquely named clusters, builds and loads the two product images, deploys real controller/collectors through Helm, executes all E2E-01–22 scenarios, records sanitized artifacts/JUnit, and deletes only its owned clusters. The user's current kubecontext and Minikube are not used or changed.

## Run

Prerequisites: a running Linux Docker engine (Docker Desktop works), Go matching go.mod, kubectl, Helm, Python 3.10+ and a kernel supporting tc/netem. The suite installs no CD platforms. About 6–8 GiB of Docker memory is appropriate for two single-control-plane nodes and the small test workloads.

```sh
make kind-tools     # local .cache/bin/kind v0.27.0
make e2e            # complete lifecycle; node image defaults to v1.32.2
```

On restricted local file permissions, use project caches:

```sh
export GOPATH="$PWD/.cache/go"
export GOMODCACHE="$PWD/.cache/go-mod"
export GOCACHE="$PWD/.cache/go-build"
export BUILDX_CONFIG="$PWD/.cache/buildx"
```

For iterative diagnosis:

```sh
make kind-up
make images IMAGE=cd-snoop:e2e TOOLS_IMAGE=cd-snoop-network-tools:e2e
make kind-load-images
make kind-deploy
KIND_CASES=E2E-13 make kind-test
make kind-down
```

`KIND_CASES` selects comma-separated scenarios locally. CI explicitly clears it so all 22 are mandatory. `KIND_FAIL_FAST=1` is an optional local diagnosis setting. `KIND_KEEP_ON_FAILURE=1` explicitly preserves a failing `make e2e` environment for diagnosis; otherwise cleanup runs on failure/interruption. Phased commands intentionally retain state until kind-down. KIND and node-image versions can be explicitly overridden with KIND and KIND_NODE_IMAGE; defaults are reproducible versions compatible with the client-go baseline.

## Test topology and injection boundaries

- **Monitor cluster:** production controller image, production collector image, separate Spinnaker/Argo log emitters and a test-only TLS fault proxy.
- **Target cluster:** actual Kubernetes API, collector-only Helm installation and a simulated agent log pod.
- The fault proxy forwards authenticated traffic to the **real two Kubernetes APIs**. `/source` carries monitor API/informer/log/exec traffic. `/direct` targets the downstream API. `/management` independently targets the monitor API for concurrent two-API scenarios. The Rancher simulator exposes `/ping`, `/v3/clusters/c-test` and `/k8s/clusters/c-test` to the downstream API.
- Canonical target aliases allow the scheduler queue test to use four distinct registry clients across the two physical APIs. This does not claim four physical clusters or real Rancher-tunnel compatibility.

The test helper is built as a static Go binary and copied into a tools-image pod at test time. It is not included in a product image or a third maintained image. Only that fixture pod runs as root with NET_ADMIN; it has no host networking, no host mounts and no service-account token. All product deployments retain their restricted security settings.

`tc netem` runs on **the fixture pod's eth0**, with a filter selecting only replies from its TLS port 8443. Admin forwarding on port 8080 is unaffected. No host, KIND-node/control-plane or Minikube qdisc is changed. Every profile is bounded and cleared after use; fixture shutdown and lifecycle cleanup also remove it. Fault settings live in faults/profiles.json. Loss uses seed 42; measured drops, timing, sizes and active qdisc output are recorded rather than assuming a configured profile actually took effect.

Application-layer scenarios use a programmable proxy: real TCP RST via SO_LINGER, HTTP 502/504, a 500ms body delay, truncated Content-Length, bounded holds and a 15-second simulated downstream connection outage. The actual APIs remain healthy/reachable through native test kubeconfigs. These tests isolate diagnostic behavior and network paths; they do not disrupt a real control plane or install Rancher.

## Assertions

| ID | Observable assertion |
|---|---|
| 01 | Healthy records ingested, zero incidents |
| 02 / 03 | Each platform independently triggers within the scheduling allowance, authenticated native API evidence and successful actual collector exec |
| 04 | Both 502 and 504 proxy faults with healthy direct API produce suspected proxy/tunnel classification |
| 05 | Fifteen-second downstream link outage breaks actual test connections and yields downstream/shared-path suspicion |
| 06 | 5% and 10% netem profiles cause actual packet drops; measured transfers remain in reports; 500ms/100ms delay/jitter and bandwidth cap affect actual timing |
| 07 | TCP RST counter increases and proxy probe fails |
| 08 | Slow body transfer measured at least 450ms |
| 09 | Declared 2048-byte body cut at 128 bytes is reported incomplete |
| 10 | 100 observations, one incident and one investigation |
| 11 | Both platform observations join the same known target/path incident; optional parity coverage does not require both platforms in production |
| 12 | Source replacement changes pod UID and monitoring/investigation resumes |
| 13 | Existing log connection is forcibly interrupted; reconnect metric increases and replay adds no duplicate observations |
| 14 | Controller restart creates a new session and monitoring resumes; no durable-state claim |
| 15 | Removing the target collector produces partial coverage |
| 16 | Overall deadline is enforced and the next investigation actually runs after capacity is released |
| 17 | Four queued canonical clients across two actual API servers reach the configured two-worker limit without exceeding it and all drain |
| 18 | Shell payload/unknown workflow remains data and reaches no exec; command catalog rejection is additionally covered by the production executor tests |
| 19 | Non-allowlisted endpoint reaches neither API probes nor exec |
| 20 | Synthetic credential canary is redacted from reports and runtime logs |
| 21 | A real observed 502 is cleared before triggering investigation; later passing probes classify transient/inconclusive |
| 22 | New Secret kubeconfig is projected/rescanned, resolves the new identity and successfully probes the real API without restarting the controller |

Scenarios reset the controller and emitters for isolation. Within-case restart/reconnect/rotation checks preserve their original process where required. Multiline and detailed executor/registry contracts also retain their existing unit/race tests; live tests do not expose a dangerous arbitrary-command endpoint just to test its rejection.

## Evidence and cleanup

`.cache/kind/artifacts/<run-id>/` contains JUnit XML, machine-readable case outcomes, redacted controller reports, pod metadata and fault/drop statistics. Raw source logs, Secrets, kubeconfigs, TLS private keys and webhook files are excluded. A redaction failure emits a safe failure message and scrubs the synthetic canary from saved artifacts.

Generated credentials are held only in a private `.cache/kind/runs/<run-id>/private/` directory and temporary Secrets in owned clusters. Normal cleanup deletes the credentials directory as well as both clusters. The state marker records ownership; cleanup refuses unowned cluster names and always passes explicit private kubeconfig files. Never upload the full `.cache/kind/runs` directory. The existing workflow uploads only the artifacts directory and performs an additional always-run cleanup step.

Current results and platform limitations are recorded in specs/IMPLEMENTATION.md. Passing KIND does not validate real Spinnaker/Argo/Rancher installations, AWS ENA counters or production networking.
