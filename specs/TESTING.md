# CD Snoop validation

The default mandatory PR gate is lightweight: unit + race + integration + two-cluster KIND, with simulated Spinnaker, Argo CD and Rancher. Real installations are optional profiles, not prerequisites for every PR.

## Two-cluster topology

1. cd-management: actual controller, pre-deployed actual tools-image collector, separate labeled fixture pods emitting representative Spinnaker and Argo CD logs, and configurable Rancher/proxy simulator.
2. target: actual Kubernetes API and pre-deployed actual tools-image collector.

Use the same two product images for controller, collectors and suitable fixture commands; test-only third-party fault infrastructure is not a third maintained product image. Mount test kubeconfigs as Secrets. Ensure API addresses are reachable from the controller and collectors, not merely from the host. Keep direct access independent of the faulted proxy. Simulate Rancher endpoints/tunnel symptoms explicitly; do not describe simulator results as proof of real Rancher compatibility.

## Mandatory scenario matrix

Use E2E-01–22 IDs and expected results in PRD.md section 12.1 as acceptance tests. All are required:
healthy logs; Spinnaker failure; Argo failure; proxy-only failure; downstream failure; packet loss; reset; slow transfer; partial body; 100-error correlation; cross-platform correlation; pod replacement; stream reconnection/replay; controller restart; missing collector; timeout release; concurrent cluster failures; forbidden command; invalid endpoint; redaction; recovered transient fault; kubeconfig addition.

For each scenario capture emitted log input, fault start/end, observed event and incident IDs, execution start, report, expected classification/limitations and assertions. Test both adapters against the same contract; include source-specific multiline formats and false positives.

“Immediate” means scheduling on the first event without correlation-window delay. Use a bounded, documented local scheduling allowance and assert start before subsequent fixture events. Do not invent a production latency SLA.

For correlation, send 100 related failures within the configured window and assert one incident/investigation, retained counts, both source identities and no restart/cancellation. Different path/category/cluster keys must not collapse incorrectly. For restart assert fresh monitoring with documented state loss, not durable incident recovery. For concurrency use multiple canonical targets across both clusters and assert observed in-flight work never exceeds limits.

## Fault injection

Use a test-only programmable proxy for HTTP 502/504, abrupt TCP resets, 500ms latency with 100ms jitter, throttling, interrupted large OpenAPI response and 15s outage. Inject actual packet loss at 5% and 10% using Linux tc netem in isolated test network namespaces, scoped to test traffic. HTTP errors alone do not count as packet-loss tests.

Keep the host network, KIND control-plane availability and unrelated workloads untouched. Grant NET_ADMIN only to isolated fault helpers when needed. Always remove qdiscs/rules in cleanup traps. Never grant production collectors these privileges to make tests pass.

Use reproducible seeds where supported, known payload sizes and bounded polling. Assert measurable retransmission/loss or an explicit unavailable signal for unsupported collectors; the required loss scenario must still verify actual injected loss through independent test evidence. For slow/partial transfer assert measured size/timing/error and partial-report behavior, not a hardcoded cause label.

## Unit and integration

- Fake Kubernetes clients for registry/informers; real HTTP fault servers for status, timeout, reset, TLS and partial body semantics.
- Pod exec transport seam for unit tests; actual pods/exec in KIND.
- Parallel-safe correlation with race detector; TTL fake clock; worker release on cancellation/error.
- Kubeconfig add/remove/rotation, canonical mappings and independent Rancher/direct paths.
- Contextual rules, replay dedup, bounded multiline/long log buffers and malformed input.
- Endpoint allowlist and command argument validation; credential redaction across JSON, Slack, errors and artifacts.
- Fake Slack HTTP destination: success, retry/failure and redaction without real messages.
- Helm rendering/lint for all installation modes, RBAC scope, secret references and restricted security contexts.
- Tool image smoke tests verify required binaries and behavior without requiring privileged host probes.

## Commands and CI

Required commands are specified in IMPLEMENTATION.md. Unit/race/integration/lint, image builds and mandatory KIND gate run in GitHub Actions. Image workflows also produce SBOM, scan results and signing/publication steps using approved internal settings. Never expose secrets to untrusted pull-request jobs.

make e2e owns setup → build/load → deploy → readiness → scenarios → artifacts → cleanup, with unique cluster names and an opt-in keep-on-failure setting. Failed assertions must fail CI. Upload sanitized controller/fixture/collector logs, reports, pod descriptions/events, Helm values with secrets removed, fault settings and version information. Cleanup must run on success, failure and interruption. Test harness waits must be bounded and report diagnostic context.

## Optional platform profiles

Real Argo CD, Spinnaker and Rancher validate actual log formats, discovery behavior and topology without changing pipeline stages or applications. AWS EKS validation is required before AWS production rollout for ENA counters and real infrastructure behavior. KIND cannot prove cloud allowance diagnosis or real agent tunnel behavior.

No tests were executed during handoff creation; this document specifies implementation acceptance.
