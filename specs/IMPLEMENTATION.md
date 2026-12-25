# Implementation plan

Status: initial implementation is underway. Foundation, registry and generic log ingestion are implemented; the full product milestones remain pending until their acceptance criteria pass. See the implementation record below.

Read PRD.md first, then ARCHITECTURE.md, DECISIONS.md and TESTING.md. Inspect the local reference operator at /Users/kostasmorfis/git/koolhandluke/k8s-deploy-monitor-operator and record which patterns and revision were used. Do not assume the empty local directory is a clone of the historical remote.

| Phase | Deliverables | Exit criteria |
|---|---|---|
| 1 Foundation | Go module, configuration validation, models, logging, Makefile, registry | Invalid config rejected; two client entries; identity mappings; rescan/rotation tests |
| 2 Log ingestion | Informers, streams, retry/replay/dedup, both adapters and matching rules | Healthy logs ignored; both platforms normalize errors; multiline, replacement and disconnect tests |
| 3 Incidents | In-memory correlation, queue, worker pool, deadlines, TTL | Immediate trigger; 100 errors produce one run; race tests; no superseding cancellation |
| 4 Diagnostics | Ready collector discovery, allowlisted exec, HTTP/API probes, three runbooks | Both clusters probed; evidence location recorded; invalid commands/targets rejected; partial reports |
| 5 Reporting and delivery | Classification, JSON, configured Slack, Prometheus, both images, Helm | Redaction verified; low-cardinality metrics; three install modes; image tool smoke checks |
| 6 KIND and CI | Two clusters, simulators, fault harness, all E2E-01–22, GitHub Actions | make e2e passes with artifacts and cleanup; unit/race/integration/lint gates |
| 7 Production preparation | Internal registry settings, SBOM/signing/scans, operational docs | Enterprise configuration supplied; optional platform profiles documented; EKS validation before AWS rollout |

Maintain a progress table with pending/in-progress/validated status, change references and exact validation commands/results. Do not mark a milestone complete based only on code existing.

## Required developer interface

Implement make build, test, test-race, lint, images, kind-up, kind-load-images, kind-deploy, kind-test, kind-down and e2e. make e2e must create two clusters, build/load both images, install charts, run mandatory scenarios, collect sanitized artifacts and clean up even on failure. Document required tool versions and resource needs.

Keep P1/P2 work out of MVP unless separately requested: durable storage, node collectors, distributed agents, historical packet capture, webhooks, status API, AI and automatic remediation.

## Inputs and known limitations

- Corporate base images/package mirrors, image registry, signing identity, Slack secret and actual kubeconfigs are deployment inputs. Use clearly documented placeholders in examples; do not invent credentials.
- Historical GitHub name differs from local directory. Verify rather than initialize or change a remote silently.
- The exported finalized PRD stops at 20,000 characters during security requirements. PRD.md identifies editorial completion; do not claim inaccessible text was recovered.
- Reference review is complete for the foundation increment; exact revision and inspected files are recorded below. No remote access was needed.
- Preserve existing user files. No commits, pushes or visibility changes have been made.


## Implementation record — December 13, 2026

Scope: the user requested the project foundation, cluster registry and generic log watcher. No Git repository or remote exists in this directory; the local Go module is `cd-snoop` rather than assuming the historical remote name.

### Operator review

Reviewed sibling `k8s-deploy-monitor-operator` at `924684d5330dfeb26df7092fe542dc9f1adf9586`:

- `internal/config/kubeconfig.go`: one file per canonical cluster, SHA256 snapshots and directory rescans.
- `internal/diagnostic/registry.go`: synchronized cluster lookup and client configuration ownership.
- `internal/watcher/manager.go`: client factory seam, rotation/removal reconciliation and bounded retries.
- `internal/watcher/informer.go`: register handlers before starting, bounded cache synchronization, tombstone-safe discovery through cache state and orderly factory shutdown.

The relationship graph query returned an empty index; direct source inspection established these patterns. No reference repository files were changed. CD Snoop adapts the architecture with an atomic last-good registry, cached clients, explicit identity aliases, independent-source retry and pod/container log streaming. Rollout hashes, debounce, CRD persistence and superseding-investigation cancellation were excluded.

| Work | Status | Evidence |
|---|---|---|
| Root Codex instructions | Implemented | Copied specs/AGENTS.md to root AGENTS.md |
| Foundation | Implemented | Go module, model contracts, strict validated config/defaults, Makefile, README and sample YAML |
| Registry | Implemented | Atomic snapshots, two-client and alias tests, additions/removals, credential rotation, concurrent reads/scans, unsafe-plugin and endpoint rejection |
| Generic watcher | Implemented | Pod informers, selected running containers, replacement/restart handling, stream bounds, cancellation, reconnect/replay/dedup, safe lifecycle output |
| Platform parsing/matching | Implemented | Shared JSON/logfmt/text adapters for both platforms, bounded multiline updates, validated YAML rules and sanitized observations; live-platform validation remains pending |
| Remaining MVP | Pending | Incidents, diagnostics, reporters, two product images, Helm, CI and all 22 KIND scenarios |

### Validation

Validation commands use project-local GOPATH, GOMODCACHE and GOCACHE under ignored `.cache/` so global cache permissions are unnecessary. Dependency checksums remain enabled. Go version: go1.27.2 darwin/arm64; module minimum 1.25.6. Dependencies initially match the reviewed operator's client-go v0.31.0 baseline.

- `go mod tidy`: passed after relocating GOPATH as well as build/module caches.
- `make test`: passed, including real HTTP pods/log transport reconnect/replay and fake-client registry/informer/lifecycle tests.
- `make build lint check-config`: passed on the final implementation (build, go vet, gofmt check and sample configuration validation).
- `make test-race`: passed for every package, including registry concurrent reads/scans and watcher lifecycle tests.
- KIND, real cluster, Spinnaker, Argo CD, Rancher and AWS tests: not run; their harnesses are not implemented in this increment.

### Deliberate limits and follow-up

The first foundation increment only counted raw records; the parser increment below now performs configured pattern detection. Strict configuration covers implemented settings only. Self-contained kubeconfigs without credential plugins/external file references are required. Replay memory is bounded per timestamp second and may duplicate records on overflow; cursors reset on source restart or registry rotation. These limits are described in README.md and must be considered when implementing adapters. The subsequent parser increment provides multiline assembly, target extraction and configurable matching for both platforms. No real-platform or KIND completion is claimed.


## Parser and YAML rule increment — December 13, 2026

Implemented the user's clarified preference for a simple known-pattern control file:

- `config/rules.yaml` selects shared case-insensitive literal matchAll/matchAny rules; `rulesFile` resolves relative to the main YAML. Inline and external rules are mutually exclusive. Schema validation rejects unknown fields, empty patterns and duplicate names.
- Shared small adapters support Spinnaker and Argo CD JSON, logfmt and text, extracting error content, available account/endpoint/application/execution fields and stack continuations.
- `internal/parsing` owns bounded per-stream multiline state, immediate first-match emission, same-ID evidence updates, finalization, registry identity resolution, redaction and safe overflow warnings.
- Watcher records now include the container restart stream ID to prevent assembling across restarts. Runtime wiring consumes parsed events internally and exposes aggregate first-observation/update counts without printing log evidence.
- Corrected a pre-existing flaky watcher test: its peak-stream accounting now measures synchronous reader closure rather than the scheduling of a cancellation goroutine. Product stream-limit behavior did not change.

### Read-only local source review

User clarified that the platforms are source checkouts, not running installations. Found:

- `/Users/kostasmorfis/git/argo/oss/argo-cd`, revision `2107c9cbd5fd8f74f7ef8d0d610e1f137e66d50b`: inspected `controller/appcontroller.go` for logrus error/stack output and `util/app/log/log.go` for application, app-namespace and project fields.
- `/Users/kostasmorfis/git/spinnaker projects/spinnaker`, revision `183b6bd7b2e078bd5683337538d1d29a04b5fd3c`: inspected Clouddriver `KubernetesCachingAgent.java` and `KubectlJobExecutor.java` for exception/error output and prose account context.

The source-informed tests use synthetic values, not live logs. No source checkout was modified or service started. The Argo relationship graph was empty, so source text established the reviewed log fields. Earlier read-only runtime discovery found inactive OrbStack/Minikube API endpoints and no OrbStack Docker socket; these are not blockers for parser unit/transport tests.

### Validation and remaining scope

`make test test-race build lint check-config` passed after parser, matcher, bounds, identity ambiguity, base-endpoint mapping, credential-redaction and source-informed format tests. Project-local Go caches were used. The full test suite includes existing HTTP reconnect and informer lifecycle checks.

Limits are documented in README.md: known formats/continuations only, fixed idle window, bounded truncation, best-effort redaction, explicit identity mappings, restart-based config updates. Incident creation, runbook execution, external reporting and all KIND/live-platform profiles remain pending. No Git initialization, commits, pushes or visibility changes occurred.


## Incident correlation and scheduling — December 14, 2026

Implemented leading-edge scheduling in `internal/incident` and wired it into the parser callback. First match queues immediately, repeated observations aggregate, and same-ID multiline updates replace evidence without increasing the observation count or restarting work. One platform works independently; tests also retain optional cross-platform correlation coverage.

Reviewed the existing operator's `internal/dispatch/dispatcher.go` for its bounded worker pool before implementing the incident-owned scheduling boundary. A current code-relationship query had an empty index, so direct source inspection and tests established the wiring. The source operator was not modified.

Key refinements: use canonical target + source-cluster/connection-mode/endpoint path + category + workflow; preserve proxy prefixes and conservatively isolate unresolved identities. The workflow discriminator prevents suppressing another runbook. The window is fixed at first arrival, with active/queued work always preserved. Retained late updates keep their original incident; orphan updates cannot schedule work. Terminal retention is measured from completion. All policy details and memory limits are in README.md.

Added validated controller limits for incident count, observations and evidence bytes. Admission errors expose queue/evidence/incident overload. Copied snapshots retain bounded observations and partial check results. Cooperative overall and per-check deadlines, panic containment, retention cleanup and cancellation are implemented. Unknown/raw investigator error strings are not published. The runtime investigator explicitly returns partial/not_implemented; real checks remain phase 4.

Validation: `make test test-race build lint check-config` passed with project-local Go caches. Tests cover 100 concurrent errors, immediate triggering, single active run, multiline updates, late updates, fixed windows, active preservation, path/category isolation, queue overflow, evidence caps, expiration, cooperative timeouts, partial evidence/redaction, shutdown and panic containment. The final additions test parser-to-scheduler wiring independently for Spinnaker and Argo CD and snapshot ownership.

Phase 3 is implemented and locally validated; phases 4–7 remain pending. Live CD platforms, KIND, real network faults and production validation were not run. No commits, pushes or visibility changes were made.


## Actual diagnostics and deterministic runbooks — December 15, 2026

Implemented `internal/diagnostic` and replaced the scheduler's placeholder investigator with actual checks. Reviewed the reference operator's `internal/investigation/runbook.go` and `orchestrator.go` before adapting the investigator boundary; its superseding-cancellation behavior was excluded. The relationship graph query was empty, so direct source inspection established the seam.

Delivered:

- Private registry connection copies, refreshed atomically with credential rotation, for authenticated HTTP and pods/exec; public snapshots remain credential-free.
- Controller DNS/TCP/TLS and authenticated version/readiness/OpenAPI probes with verified CA, no redirects, bounded body reads, status/size/phase timing evidence and no stored response bodies.
- Explicit Rancher topology, management API and proxied API comparisons, plus sampled server/agent pod health/restarts/logs.
- Discovery of pre-deployed ready collectors and real SPDY exec with a fixed command catalog, bounded stdout/stderr, exit codes, actual execution location and no shell or tokens in arguments.
- Network tools and sampled TCP-counter deltas; typed unavailable/unsupported/timeout/skipped evidence, per-check and overall deadlines, bounded check concurrency and deterministic result order.
- Suspected-path classifications with limitations; no confirmed root-cause or automatic recovery claim.
- Strict diagnostic configuration, sample topology and operating/RBAC/trust instructions in README.md.

Validation: `make test test-race build lint check-config` using project-local caches. Synthetic tests cover authenticated TLS HTTP, untrusted CA, redirect refusal, 403/502/503, partial/oversize transfer, deadlines, fixed command/target rejection, missing collector/tool, output limits/redaction, same-cluster collectors, nstat deltas, trusted Rancher comparison, source/target validation, private CA-copy ownership, real SPDY upgrade request rejection, real component log API requests and scheduler result preservation. An initial race in test-server ErrorLog setup was corrected by configuring it before starting the fixture server. Final result: all tests, race checks, build, vet/format checks and sample configuration validation passed.

Phase 4 code is implemented and locally tested. Successful real collector exec, real platforms and two-cluster KIND faults are not validated yet; those remain delivery/acceptance work. Internal images, Helm and external reporters/metrics remain phase 5, and mandatory KIND/CI remains phase 6. No reference code, live platform or repository visibility was modified; no commits or pushes occurred.


### Current milestone status

| Phase | Current status |
|---|---|
| 1 Foundation/registry | Implemented, locally validated |
| 2 Ingestion/parsers/rules | Implemented, locally validated |
| 3 Correlation/scheduling | Implemented, locally validated |
| 4 Diagnostic checks/runbooks | Implemented; local synthetic/transport tests passed; real collector execution acceptance pending |
| 5 Reporting/images/Helm | Pending |
| 6 KIND/faults/CI | Pending |
| 7 Production preparation | Pending |


## Reporting, two images and Helm — December 15, 2026

### Existing work checked

The repository now has origin `git@github.com:koolhandluke/cd-snoop.git`. The existing working tree contained earlier implementation changes and the user's tracked CI/image/chart work. No reset, commit or push was performed. Inspected all three existing workflows, Dockerfile, Makefile and chart before extending them.

Read-only GitHub inspection through gh-axi found successful main-branch CI and Integration Tests runs `49351889425` and `49351889470`, plus successful initial runs `49232434268` and `49232434262`. These green runs cover the previously committed code, not this working tree. The previous integration workflow created two KIND clusters and waited for a controller deployment; behavioral tests were commented out. The release built one image, and the chart only rendered the controller.

### Delivered

- `internal/reporter`: bounded redacted schema-versioned JSON snapshots, process session identity, optional Secret-file Slack delivery with bounded retries, independent per-destination queues, explicit drop/failure metrics and shutdown draining. Scheduler completion, queued cancellation and retained late evidence trigger snapshots without running network reporting inside the incident lock.
- Prometheus counters and finite-label incident/queue/report gauges, active/error log-stream metrics, process health/readiness endpoints and configurable listener. JSON stdout is separate from stderr lifecycle output. No real Slack webhook was contacted.
- Two product image definitions: retained/enhanced root controller Dockerfile, linked from images/controller, plus a separately maintained tools image and tool smoke script. Both non-root, with configurable Alpine-compatible base references, no Netshoot dependency and a credential/cache-excluding Docker context.
- Extended the existing Helm chart with controller, collector and combined installation modes, private image pull Secrets, optional required digests, preserved controller selector, distinct collector labels, Secret mounts, runtime schema/config rendering, resource limits, restricted security contexts, probes, metrics Service, namespace RBAC and explicit optional non-resource API permissions.
- Extended the existing CI with both-image smoke/security/SBOM checks and all-mode chart validation. Extended two-cluster integration to require an actual incident with successful authenticated API probes and actual collector `ss` exec, using the tools image for simulated logs. Added unconditional cleanup. This remains a subset of the mandatory 22-scenario suite.
- Extended tag release for both inspected/scanned images, digest signing and SBOM attestation using GitHub OIDC. Existing GHCR repository paths are retained; visibility is not modified. The user has no approved internal base references, so development defaults are available and release publishing requires approved digest-pinned GO_BASE/RUNTIME_BASE/TOOLS_BASE repository variables.
- Reviewed the reference operator's `internal/dispatch/slack.go` before adapting its webhook pattern; bounded queues, redaction, retries and redirect refusal are specific to this implementation. Relationship-graph lookup remained empty; direct source inspection established the integration points.

### Validation

Passed locally:

- `make test test-race build lint check-config chart-test` with project-local Go caches.
- Reporter tests for redaction, valid bounded fallback JSON, session identity, terminal/late snapshots, fake-transport Slack retries, independent queue behavior under a slow Slack endpoint, overflow and finite metrics labels.
- Helm render/runtime-schema validation in all three modes, controller-selector isolation, no wildcard/Secret-read RBAC, private Secret references, digest/invalid-mode checks, chart lint and successful `.cache/chart/cd-snoop-0.1.0.tgz` packaging.
- `actionlint v1.7.7` including shellcheck, `sh -n` for the tool script, YAML parsing and `git diff --check`. Corrected its unused shell-loop variable finding. Trivy and Helm setup action tags were verified against their upstream repositories; matrix SBOM artifact names are distinct.

Blocked/not run:

- `make images` attempted and failed because Docker's OrbStack socket is absent. Neither image was built locally; tool installation/build-time smoke checks, vulnerability scans, generated SBOMs and signing are configured but have not executed for this working tree.
- Updated GitHub Actions and new KIND behavioral assertions have not run remotely because changes were not pushed. No service, collector, cluster or Slack destination was deployed or contacted.
- Production publishing awaits approved internal base digests (none supplied). CPU-architecture validation beyond the release runner's Linux amd64 remains deployment acceptance work.

### Current status after this increment

| Phase | Status |
|---|---|
| 1 Foundation/registry | Implemented and locally validated |
| 2 Ingestion/parsers/rules | Implemented and locally validated |
| 3 Correlation/scheduling | Implemented and locally validated |
| 4 Diagnostics/runbooks | Code and local transport tests pass; live collector acceptance awaits KIND |
| 5 Reporting/images/Helm | Code/chart implemented; image build, scan and publish acceptance blocked on Docker/base inputs |
| 6 KIND/faults/CI | Existing workflows extended; one behavioral smoke scenario defined; full E2E-01–22 matrix pending |
| 7 Production preparation | Pending |


## Full KIND matrix and fault injection — December 15, 2026

### Implementation

Extended the existing `.github/workflows/integration.yaml` to invoke the complete local `make e2e` lifecycle, with pinned KIND installation, explicit all-case selection, sanitized artifact/JUnit upload, timeout and always-run cleanup. Other existing CI/release workflows are preserved. Added make targets kind-tools, kind-up, kind-load-images, kind-deploy, kind-test, kind-down and e2e.

The Python harness creates uniquely named owned clusters and private kubeconfigs, uses native internal endpoints only for its own two APIs, deploys the real images/chart, and drives actual logs, report output, metrics, registry projection and collector exec. The Go fault fixture is copied into a tools-image pod; there is no new product image. Source/target API routes remain independently testable. The isolated fixture supports authenticated admin control, real RST, 502/504, partial/slow bodies, bounded holds/outages and port-scoped tc/netem (5%/10% loss seeded 42, 500ms/100ms jitter, bandwidth cap). Added tc to the existing tools image; production command allowlisting still does not permit arbitrary tc commands.

All 22 scenario IDs have explicit assertions and machine-readable results. Cases test each CD platform independently and optional cross-platform correlation. Concurrency exercises four clients across the two physical APIs. Unknown workflow/shell payload and non-allowlisted targets reach no exec; the production catalog rejection unit test is additionally required by the integration job. Case isolation resets emitters/controller; within-case restart/reconnect/registry assertions preserve the process where needed.

### Diagnosis and regressions found by live validation

- Corrected a target-collector release-name assumption using explicit fullnameOverride.
- Native production exec succeeded while proxied exec failed: the test proxy negotiated HTTP/2, which cannot carry SPDY upgrades. Added a failing HTTP/1-upgrade/auth-forwarding regression before forcing HTTP/1.1 on the fixture's upstream transport; regression and actual collector execution then passed. Production exec code was not weakened.
- The disconnect fault initially applied only to newly opened streams. A failing existing-stream regression led to dynamic arming on the current response writer. Actual reconnect/replay then passed without duplicates.
- Hardened fixture port forwarding against container restart races, used explicit private kubeconfigs for delete as well as create, and verified cleanup never touches Minikube/default context. Temporary probes were removed.

### Completed validation

Completed **fresh full `make e2e` run `1216030453-0095d9`: 22/22 passed, JUnit failures 0**. Scenario runtime 407.1 seconds plus setup/build/cleanup. Environment: Docker Desktop 29.1.2, Linux arm64, KIND 0.27.0, node Kubernetes 1.32.2. Both product images built and tool smoke checks ran. Actual positive drop counters, faulted-channel OpenAPI bytes and timed delay/bandwidth effects were captured.

Confirmed after the complete lifecycle: no owned test containers, no active ownership state, and no private generated credentials directory. Current kubecontext remained orbstack; Minikube container was preserved. Evidence is in `.cache/kind/artifacts/1216030453-0095d9/`, excluding credentials/raw source logs. A stronger exact OpenAPI-payload evidence assertion was also evaluated against both saved live loss reports.

Passed final `make test-race build lint check-config chart-test`, all fixture race tests, seven Python ownership/context/cleanup tests, workflow actionlint, syntax and diff checks. No unbounded/debug instrumentation remains. No commits, pushes or remote workflow dispatches were made; updated CI awaits the next push.

### Current status

| Phase | Status |
|---|---|
| 1 Foundation/registry | Implemented, locally validated |
| 2 Ingestion/parsers/rules | Implemented, locally validated |
| 3 Correlation/scheduling | Implemented, locally validated |
| 4 Diagnostic checks/runbooks | Implemented; actual probes and collector exec pass in KIND |
| 5 Reporting/images/Helm | Implemented; native ARM64 image builds and Helm/controller/collector execution validated; production scans/signing/base approvals remain release acceptance |
| 6 KIND/fault injection/CI | Full 22-case local fresh lifecycle passed; existing GHA wired to it, remote AMD64 run pending push |
| 7 Production preparation | Pending: approved bases, private release setup, security/signing execution, optional real CD/Rancher and required pre-production EKS validation |

### First remote CI verification (2026-12-26)

Committed and pushed the implementation as `0134c16`. The remote CI Go build/lint/configuration, complete race suite and Helm validation passed. Image CI found nine fixable HIGH BusyBox findings inherited from the Alpine base; both Dockerfiles now upgrade installed base packages before adding tools. Image matrix jobs now finish independently so both scan results remain visible.

The first Linux AMD64 KIND run failed during fixture binary transfer (remote tar exit 137), before acceptance scenarios started. The fixture previously could execute a partially copied binary. Transfer now uses a staging filename, then atomic rename and an explicit ready marker after successful completion; a regression test verifies interrupted transfers cannot release the fixture. The isolated test fixture memory limit is 512Mi to allow headroom for its API proxies and transfer. Eight local harness tests pass. Remote reruns are required to verify the complete correction; no scanner thresholds or acceptance assertions were relaxed.

The network-tools scan subsequently passed remotely and locally after the package upgrade. The controller scan exposed 21 additional fixable HIGH findings in Go 1.25 and older transitive libraries. Raised the tested/build compiler baseline to Go 1.27.5 and upgraded SPDY, x/net, x/oauth2 and x/text to patched versions (including their required x/sys/x/term versions). Kept the client-go compatibility baseline unchanged. With those updates, local `make test-race build lint check-config chart-test` and all eight harness tests pass. Updated the documented compiler requirement and both build defaults. HIGH/CRITICAL scan enforcement remains enabled.

Final local image verification required x/net v0.64.0 for its remaining DNS-label finding, with required x/text v0.44.0 and x/sys/x/term updates. Both rebuilt images now pass Trivy 0.70.0 with `--severity HIGH,CRITICAL --ignore-unfixed --exit-code 1`: zero matching vulnerabilities in runtime packages and controller Go binary. The complete local race/build/lint/config/Helm checks pass again. This is development-image verification; approved internal release bases and tag signing are still separate release setup.
