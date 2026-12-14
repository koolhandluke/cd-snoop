# CD Snoop architectural decisions

Status: approved in the source conversation, December 13, 2026. PRD.md is the functional source of truth.

| Decision | Choice | Consequence |
|---|---|---|
| Execution | Pre-deployed diagnostic pods | Discover ready collectors and use pods/exec; no per-incident startup dependency |
| Authentication | Existing kubeconfig registry | Adapt operator patterns; mount Secrets, rescan and replace rotated clients |
| Incidents | In-memory MVP | Bounded retention; restart loses state; no database or CRD persistence |
| Configuration | YAML ConfigMap | Credentials separate; Helm upgrade and controlled restart sufficient |
| Tests | Lightweight two-cluster KIND | Simulated CD/Rancher by default; real platforms optional |
| Visibility | Private repository required | Record policy only; do not change visibility in this task |
| Runtime | Go and client-go | Kubernetes informers, log streams and exec |
| Packaging | Helm and GitHub Actions | Controller-only, collector-only, combined installs |
| Images | Exactly two internally built product images | cd-snoop and cd-snoop-network-tools; Netshoot reference only |
| Platforms | Equal Spinnaker and Argo CD support | Neither adapter is deferred; shared event/investigation model |
| Triggering | Leading edge, deterministic runbooks | First event starts work; later observations aggregate without cancellation |
| Future | Optional AI, node collectors and persistence | No required Holmes, database, Kafka or remediation |

Independent downstream access must bypass Rancher when testing Rancher. Distinguish canonical cluster ID, Spinnaker account, Argo destination and Rancher ID. Correlate by canonical cluster, connection path and category, preserving source evidence.

Reference operator: https://github.com/koolhandluke/k8s-deploy-monitor-operator
Local reference available at /Users/kostasmorfis/git/koolhandluke/k8s-deploy-monitor-operator. Inspect before implementation; this handoff does not claim its internals were audited. Adapt registry, informer lifecycle, worker pools, orchestrator, reporters, Helm and fake-client tests. Do not copy rollout hashing, trailing-edge debounce or superseding cancellation. Keep repositories independent.

Repository name mismatch is unresolved: historical remote is koolhandluke/-cd-snoup; requested local folder is cd-snoop. Verify remote before any later Git operation.


## Foundation implementation choices — December 13, 2026

These choices refine implementation without changing the approved product scope:

- Use a provisional local Go module path `cd-snoop`; do not invent or configure a Git remote.
- Retain the reference operator's client-go v0.31.0 compatibility baseline for this increment; production dependency review remains part of delivery work.
- Require self-contained kubeconfigs with embedded credentials and no exec/auth-provider plugins, external credential/CA files or proxy-url. This is a conservative default for secret-mounted credentials, not support for every enterprise credential mechanism. Any trusted plugin integration needs explicit design and validation.
- Atomically retain the last-good complete registry snapshot after invalid configuration. Do not silently erase healthy clients because one file is malformed.
- Keep raw log ingestion internal and emit only counts/lifecycle metadata until parser redaction and event handling exist. Do not report ingestion as implemented incident detection.
- Deduplication is bounded and best effort, per stream; it preserves repeated identical lines through occurrence counts. Overflow and discarded malformed/oversize lines produce warnings. Source restarts/credential rotation reset replay cursors.
