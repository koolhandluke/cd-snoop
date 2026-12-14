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
| Platform parsing/matching | Pending | Parser names are metadata; no incident/event processing yet |
| Remaining MVP | Pending | Incidents, diagnostics, reporters, two product images, Helm, CI and all 22 KIND scenarios |

### Validation

Validation commands use project-local GOPATH, GOMODCACHE and GOCACHE under ignored `.cache/` so global cache permissions are unnecessary. Dependency checksums remain enabled. Go version: go1.27.2 darwin/arm64; module minimum 1.25.6. Dependencies initially match the reviewed operator's client-go v0.31.0 baseline.

- `go mod tidy`: passed after relocating GOPATH as well as build/module caches.
- `make test`: passed, including real HTTP pods/log transport reconnect/replay and fake-client registry/informer/lifecycle tests.
- `make build lint check-config`: passed on the final implementation (build, go vet, gofmt check and sample configuration validation).
- `make test-race`: passed for every package, including registry concurrent reads/scans and watcher lifecycle tests.
- KIND, real cluster, Spinnaker, Argo CD, Rancher and AWS tests: not run; their harnesses are not implemented in this increment.

### Deliberate limits and follow-up

The CLI discards raw content after incrementing ingestion counts; it does not claim error detection. Strict configuration currently covers only implemented foundation settings. Self-contained kubeconfigs without credential plugins/external file references are required. Replay memory is bounded per timestamp second and may duplicate records on overflow; cursors reset on source restart or registry rotation. These limits are described in README.md and must be considered when implementing adapters. Full phase 2 remains incomplete until multiline assembly, target extraction and contextual matching exist for both platforms. No phase-wide completion is claimed on the basis of this increment alone.
