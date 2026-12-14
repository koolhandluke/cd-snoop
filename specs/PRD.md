# CD Snoop — Final Product Requirements Document

(Architecture decisions approved) Version 1.0 · December 13, 2026

CD Snoop is a Kubernetes-native, CD-platform-agnostic diagnostic service that automatically detects and investigates infrastructure and network failures affecting continuous delivery.

The service will initially support Spinnaker and Argo CD equally, with a particular focus on intermittent Rancher connectivity failures, Kubernetes API discovery errors and network packet loss.

## 1. Finalized architectural decisions

All six architectural decisions have been incorporated into the specification.

| Decision | Approved approach |
|--------|--------|
| Diagnostic execution | Pre-deployed diagnostic pods |
| Cluster authentication | Existing kubeconfig registry |
| Incident persistence | In-memory for MVP |
| Configuration | YAML ConfigMap |
| Testing | Lightweight multi-cluster KIND with optional real-platform tests |
| Repository visibility | Private |
| Repository | [koolhandluke/-cd-snoup](https://github.com/koolhandluke/-cd-snoup) |
| Implementation language | Go |
| Kubernetes library | client-go |
| Packaging | Helm |
| CI/CD | GitHub Actions |
| Container images | Two internally built images |
| Investigation approach | Deterministic runbooks |
| AI integration | Optional future enhancement |

These decisions keep the initial implementation lightweight while preserving a clear path toward production-scale operation.

## 2. Product objectives

| ID | Objective |
|--------|--------|
| G1 | Automatically detect CD infrastructure failures |
| G2 | Investigate intermittent failures immediately |
| G3 | Support Spinnaker and Argo CD equally |
| G4 | Identify the suspected failing network segment |
| G5 | Collect diagnostic evidence across multiple Kubernetes clusters |
| G6 | Correlate repeated failures into a single incident |
| G7 | Require no changes to CD pipelines or applications |
| G8 | Provide actionable, evidence-based diagnostic reports |
| G9 | Support enterprise security requirements |
| G10 | Enable future AI-assisted investigations |

### Out of scope for MVP

Automatic remediation, automatic deployment retries, persistent incident CRDs, external databases, Kafka dependencies, ephemeral container injection, mandatory AI integration and a general-purpose workflow engine.

---

## 3. Final system architecture

CD management environment

**Spinnaker**

Clouddriver logs

**Argo CD**

Application controller logs


**CD Snoop Controller**

---

YAML ConfigMap

Kubeconfig Registry



**Evidence correlation and classification**

The controller will remain independent of the deployment platforms. Diagnostic pods will remain running and ready to execute approved checks, eliminating container startup latency when a transient failure occurs.

---

## 4. Functional requirements

### 4.1 Event detection

| ID | Requirement | Priority |
|--------|--------|--------|
| FR-01 | Continuously tail Spinnaker Clouddriver logs | P0 |
| FR-02 | Continuously tail Argo CD controller logs | P0 |
| FR-03 | Configure sources using namespace and label selectors | P0 |
| FR-04 | Discover new and replacement pods through informers | P0 |
| FR-05 | Automatically reconnect interrupted log streams | P0 |
| FR-06 | Support multiline exception correlation | P0 |
| FR-07 | Support timestamp-based replay and deduplication | P0 |
| FR-08 | Extract target cluster and endpoint information | P0 |
| FR-09 | Normalize errors into a common event model | P0 |
| FR-10 | Support configurable matching rules | P0 |
| FR-11 | Monitor additional infrastructure components | P1 |
| FR-12 | Accept webhook and monitoring alerts | P2 |

### 4.2 Incident management

| ID | Requirement | Priority |
|--------|--------|--------|
| FR-13 | Trigger investigation immediately on the first error | P0 |
| FR-14 | Maintain active incidents in memory | P0 |
| FR-15 | Correlate repeated errors | P0 |
| FR-16 | Correlate errors across CD platforms | P0 |
| FR-17 | Preserve active investigations when new errors arrive | P0 |
| FR-18 | Enforce bounded investigation concurrency | P0 |
| FR-19 | Enforce per-check and investigation timeouts | P0 |
| FR-20 | Expire completed incidents from memory | P0 |
| FR-21 | Generate partial reports when checks fail | P0 |
| FR-22 | Support durable incident persistence | P1 |

### 4.3 Diagnostic execution

| ID | Requirement | Priority |
|--------|--------|--------|
| FR-23 | Discover pre-deployed diagnostic pods | P0 |
| FR-24 | Execute predefined diagnostic commands remotely | P0 |
| FR-25 | Support direct HTTP and Kubernetes API probes | P0 |
| FR-26 | Execute checks across multiple clusters | P0 |
| FR-27 | Collect stdout, stderr, exit code and execution duration | P0 |
| FR-28 | Record the actual diagnostic execution location | P0 |
| FR-29 | Support restricted pod-level diagnostics | P0 |
| FR-30 | Support approved node-level diagnostic collectors | P1 |
| FR-31 | Support historical packet capture | P2 |

---

## 5. Configuration

All operational configuration will be supplied through YAML files mounted from Kubernetes ConfigMaps.

Credentials will be supplied separately through approved Secret management mechanisms.

### Proposed configuration

```yaml
controller:
  workers: 10
  queueSize: 1000
  investigationTimeout: 60s
  correlationWindow: 60s
  incidentRetention: 30m

clusters:
  kubeconfigDirectory: /etc/cd-snoop/kubeconfigs
  rescanInterval: 10m

sources:
  - name: spinnaker
    cluster: cd-management
    namespace: spinnaker
    selector: app=spin-clouddriver
    parser: spinnaker

  - name: argocd
    cluster: cd-management
    namespace: argocd
    selector: app.kubernetes.io/name=argocd-application-controller
    parser: argocd

diagnostics:
  namespace: cd-snoop
  podSelector: app=cd-snoop-network-tools
  commandTimeout: 20s

reporting:
  json:
    enabled: true

  slack:
    enabled: false

  prometheus:
    enabled: true
```

### Matching rules

```yaml
rules:
  - name: openapi-connectivity
    category: network-connectivity

    matchAll:
      - "/openapi/"

    matchAny:
      - "connection reset"
      - "unexpected EOF"
      - "timeout"
      - "deadline exceeded"

    workflow: cluster-connectivity

  - name: kubernetes-connectivity
    category: network-connectivity

    matchAny:
      - "connection refused"
      - "TLS handshake timeout"
      - "i/o timeout"

    workflow: cluster-connectivity
```

Rules must include sufficient Kubernetes endpoint or component context to avoid triggering investigations for unrelated application errors.

For the MVP, configuration changes can be applied through a Helm upgrade and controlled controller restart. Dynamic ConfigMap reload can be added later.

---

## 6. Multi-cluster management

Reuse the kubeconfig management patterns from your existing [k8s-deploy-monitor-operator](https://github.com/koolhandluke/k8s-deploy-monitor-operator).

The cluster manager will load kubeconfigs, maintain a client registry, periodically rescan configuration and manage credential rotation.

**Kubeconfig directory**

Secret-mounted cluster credentials

**Cluster Manager**

Discovery · Health checks · Credential rotation

**Cluster Registry**

Canonical cluster ID → Kubernetes client


The registry must distinguish the canonical cluster identity from Spinnaker account names, Argo CD destination URLs and Rancher cluster IDs.

**Critical requirement:** Independent downstream kubeconfigs must not route through Rancher when Rancher itself is being investigated.

Clusters that cannot be accessed independently shall be reported as having limited diagnostic coverage.

---

## 7. Incident correlation

Unlike the existing deployment monitor, CD Snoop will use leading-edge triggering rather than trailing-edge debouncing.

Additional errors update the incident rather than cancelling or restarting diagnostics.

The initial correlation key will be based on target cluster, connection path and error category.

Each incident will retain source-specific observations, timestamps, affected CD platforms, investigation results and classification.

### Incident lifecycle

Because MVP persistence is in-memory, active incident state will be lost when the controller restarts. Previously emitted reports will remain available in the organization's log aggregation system.

---

## 8. Diagnostic runbooks

### Runbook 1 — Kubernetes API connectivity

| Check | Purpose |
|--------|--------|
| DNS resolution | Resolve endpoint and detect DNS failures |
| TCP connection | Detect connectivity and routing problems |
| TLS negotiation | Detect handshake and certificate issues |
| `/version` | Validate basic API connectivity |
| `/readyz` | Determine API readiness |
| `/openapi/v2` | Reproduce original discovery failure |
| `/openapi/v3` | Compare API discovery behavior |
| Response size | Identify large-transfer problems |
| Response timing | Identify connection, server and transfer latency |

### Runbook 2 — Rancher connectivity

| Check | Location |
|--------|--------|
| Rancher `/ping` | CD cluster |
| Rancher `/v3/clusters/ID` | CD cluster |
| Proxied Kubernetes API | CD cluster |
| Direct Kubernetes API | Target cluster |
| Rancher Server logs | Rancher cluster |
| Rancher Server pod health | Rancher cluster |
| Rancher agent logs | Target cluster |
| Rancher agent restarts | Target cluster |
| Tunnel disconnects and reconnections | Both clusters |

### Runbook 3 — Network diagnostics

| Tool | Diagnostic evidence | Priority |
|--------|--------|--------|
| `curl` | DNS, TCP, TLS and HTTP timings | P0 |
| `ss` | Per-connection TCP statistics | P0 |
| `nstat` | TCP retransmission counters | P0 |
| `mtr` | Network path and packet loss | P0 |
| `dig` | DNS diagnostics | P0 |
| `ip` | Routing, interfaces and drops | P0 |
| `openssl` | TLS diagnostics | P0 |
| `ethtool` | AWS ENA networking counters | P1 |
| `conntrack` | Connection tracking exhaustion | P1 |
| `tracepath` | Path MTU | P1 |
| `tcpdump` | Packet-level evidence | P2 |

Node-level checks require separately approved runtime permissions and host networking access.

The MVP must explicitly identify when a diagnostic result is from a separate pod rather than the actual failing CD controller network namespace.

### Root cause classification

| Evidence | Suspected cause |
|--------|--------|
| Rancher management API fails | Rancher availability or upstream connectivity |
| Rancher management API passes, proxied API fails, direct API passes | Rancher proxy or tunnel |
| Both direct and proxied APIs fail | Downstream API or shared network |
| Small API requests pass, OpenAPI fails | Response transfer, proxy timeout or schema issue |
| TCP retransmissions increase | Network degradation |
| ENA allowance counters increase | Possible EC2 networking saturation |
| Rancher agent reconnects during failure | Possible tunnel interruption |
| All diagnostic probes pass | Transient failure or insufficient evidence |

Classification must include supporting observations and limitations. It must not claim a confirmed root cause based solely on correlation.

---

## 9. Diagnostic pod deployment

Exactly two internally maintained container images will be required.

**cd-snoop**

Controller image

---

Go binary

Informers

Event processing

Investigation engine

Report generation

**cd-snoop-network-tools**

Diagnostic image

---

Approved base image

Selected network utilities

No Netshoot dependency

Configurable security context

Internal registry

Netshoot will be used as a reference for networking tools, not deployed or consumed directly.

### Deployment model

| Component | Kubernetes resource | Initial replicas |
|--------|--------|--------|
| CD Snoop controller | Deployment | 1 |
| Standard diagnostic collector | Deployment | 1 per relevant cluster |
| Node diagnostic collector | Optional DaemonSet, P1 | Selected nodes |

The Helm chart will support separate installation modes: controller-only, collector-only and combined.

The controller will initially use Kubernetes `pods/exec` to execute allowlisted commands in existing collector pods. No remote execution server needs to be built into the diagnostic image.

An important security consideration is that Kubernetes RBAC cannot restrict `pods/exec` to particular commands. The execution credentials must therefore be tightly scoped to isolated diagnostic namespaces, with the controller enforcing the command allowlist.

---

## 10. Reuse from the existing deployment monitor

| Existing pattern | CD Snoop implementation |
|--------|--------|
| Kubeconfig loader | Adapt |
| Cluster manager | Adapt |
| Cluster registry | Adapt |
| Informer lifecycle | Adapt |
| Event dispatcher | Adapt |
| Worker pool | Adapt |
| Investigation interface | Adapt |
| Investigation orchestrator | Adapt |
| Slack reporter | Adapt |
| Helm chart | Adapt |
| Fake Kubernetes clients | Reuse testing patterns |
| Deployment template hashing | Not required |
| Trailing-edge debounce | Replace |
| Superseding investigations | Replace with incident aggregation |
| CRD persistence | Defer |
| Holmes AI | Defer |

The projects will remain separate repositories. Shared libraries may be extracted later when the common interfaces have stabilized.

---

## 11. Repository structure

```text
cd-snoop/
├── AGENTS.md
├── README.md
├── Makefile
├── go.mod
├── go.sum
│
├── cmd/
│   └── monitor/
│       └── main.go
│
├── internal/
│   ├── config/
│   ├── models/
│   ├── watcher/
│   │   ├── manager.go
│   │   ├── informer.go
│   │   └── logstream.go
│   ├── adapters/
│   │   ├── spinnaker/
│   │   └── argocd/
│   ├── matcher/
│   ├── correlation/
│   ├── dispatch/
│   ├── investigation/
│   ├── diagnostic/
│   │   ├── registry.go
│   │   └── report.go
│   ├── executor/
│   │   ├── http.go
│   │   ├── kubernetes.go
│   │   └── pod.go
│   └── reporter/
│
├── images/
│   ├── controller/
│   │   └── Dockerfile
│   └── network-tools/
│       ├── Dockerfile
│       └── test.sh
│
├── config/
│   ├── sources.yaml
│   ├── rules.yaml
│   └── clusters.yaml
│
├── workflows/
│   ├── connectivity.yaml
│   ├── network.yaml
│   └── rancher.yaml
│
├── chart/
│   └── cd-snoop/
│
├── test/
│   ├── fixtures/
│   ├── integration/
│   ├── e2e/
│   └── kind/
│       ├── cluster.yaml
│       ├── setup.sh
│       ├── deploy.sh
│       ├── test.sh
│       ├── faults/
│       └── cleanup.sh
│
├── docs/
│   ├── PRD.md
│   ├── architecture.md
│   ├── security.md
│   ├── testing.md
│   └── decisions.md
│
└── .github/
    └── workflows/
        ├── ci.yaml
        ├── e2e.yaml
        └── images.yaml
```

---

## 12. Testing architecture — KIND

KIND testing is a mandatory MVP deliverable and a required GitHub Actions gate.

The default test suite will use two KIND clusters, simulated CD components and a configurable Rancher proxy simulator.

Real Spinnaker, Argo CD and Rancher installations will not be mandatory for every pull request.

**KIND cluster 1 — CD management**

**Spinnaker simulator**

Representative error logs

**Argo CD simulator**

Representative error logs

**CD Snoop controller**

Actual production code under test

Rancher simulator

Fault-injecting proxy

Diagnostic pod

Actual tools image

Controlled connectivity and fault injection

**KIND cluster 2 — Target**

Kubernetes API

Actual control plane

Diagnostic pod

Pre-deployed collector

### 12.1 Mandatory end-to-end scenarios

| ID | Scenario | Expected behavior |
|--------|--------|--------|
| E2E-01 | Healthy CD logs | No incident |
| E2E-02 | Spinnaker OpenAPI failure | Immediate investigation |
| E2E-03 | Argo CD API failure | Same diagnostic engine invoked |
| E2E-04 | Proxy failure, healthy direct API | Proxy path suspected |
| E2E-05 | Downstream API connectivity failure | Downstream path suspected |
| E2E-06 | Controlled packet loss | Network degradation evidence captured |
| E2E-07 | TCP connection reset | Error detected and investigated |
| E2E-08 | Slow OpenAPI transfer | Timing evidence captured |
| E2E-09 | Partial response transfer | Incomplete transfer detected |
| E2E-10 | 100 repeated failures | One correlated incident |
| E2E-11 | Both platforms report failures | Cross-platform correlation |
| E2E-12 | Source pod replacement | Log watcher recovers |
| E2E-13 | Log stream disconnect | Reconnection and replay |
| E2E-14 | Controller restart | Monitoring resumes |
| E2E-15 | Diagnostic pod unavailable | Partial report |
| E2E-16 | Investigation timeout | Worker capacity released |
| E2E-17 | Concurrent cluster failures | Concurrency limits respected |
| E2E-18 | Unauthorized diagnostic command | Execution rejected |
| E2E-19 | Invalid target endpoint | Execution rejected |
| E2E-20 | Sensitive data in logs | Redacted report |
| E2E-21 | Network recovers before checks | Inconclusive or transient classification |
| E2E-22 | New cluster kubeconfig added | Cluster registry updated |

### 12.2 Network fault injection

Use a test-only fault proxy and Linux `tc netem` within isolated test network namespaces.

| Fault | Proposed test parameters |
|--------|--------|
| Packet loss | 5%, 10% |
| Latency | 500 ms |
| Jitter | 100 ms |
| Bandwidth restriction | Configurable |
| Connection reset | Terminate active connections |
| HTTP gateway error | 502 / 504 |
| Partial OpenAPI response | Interrupt response body |
| Temporary network outage | 15 seconds |

Fault injection must be isolated from the host network and unrelated workloads. Tests should use reproducible fault settings, bounded timeouts and observable assertions.

### 12.3 Developer commands

```bash
# Build and validate
make build
make test
make test-race
make lint

# Build both container images
make images

# Manage KIND environment
make kind-up
make kind-load-images
make kind-deploy
make kind-test
make kind-down

# Complete automated E2E lifecycle
make e2e
```

`make e2e` must create the clusters, build and load images, install Helm charts, execute all mandatory test scenarios, capture failure artifacts and clean up.

### 12.4 Extended testing profiles

| Profile | Environment | Required for every PR |
|--------|--------|--------|
| Unit | Go unit tests and race detector | Yes |
| Integration | Fake clients and HTTP fault servers | Yes |
| KIND | Two clusters and simulated CD components | Yes |
| Argo CD | Real Argo CD installation | No |
| Spinnaker | Real Spinnaker installation | No |
| Rancher | Real Rancher Server and agent | No |
| AWS EKS | Actual ENA, VPC and managed control plane | Before production rollout |

KIND validates Kubernetes integration and diagnostic behavior, but cannot establish the accuracy of AWS-specific network allowance diagnostics. Those require EKS testing.

---

## 13. Security requirements

| Requirement | MVP |
|--------|--------|
| Private GitHub repository | Required |
| Approved internal container base images | Required |
| Internal registry publication | Required |
| Digest-pinned production images | Required |
| Vulnerability scanning and SBOM | Required |
| Image signing | Required |
| Non-root controller | Required |
| Least-privilege RBAC | Required |
| Isolated diagnostic namespaces | Required |

## 14. Handoff completion and acceptance criteria

Editorial completion, December 13, 2026: the source chat export stops within section 13 at its 20,000-character limit. Sections 1–12 and the available security rows above preserve the finalized PRD. The following completion makes the handoff actionable; it is not a recovered verbatim continuation.

- Keep kubeconfigs and Slack credentials in Secrets, never ConfigMaps, reports or source control.
- Validate target endpoints against configured cluster identities and approved destinations; reject arbitrary URLs, shell fragments and non-allowlisted commands.
- Redact credentials and sensitive log fields before storage, JSON output, Slack delivery and test artifact collection.
- Use bounded queues, log buffers, evidence sizes and incident retention. Report queue overflow and unavailable diagnostics explicitly.
- Apply minimal namespace-scoped pod discovery, pod log and pods/exec permissions. Host networking and elevated capabilities are optional, separately approved P1 features.
- MVP acceptance requires parity between both platform adapters, immediate first-event execution, cross-platform correlation without restarting active work, multi-cluster independent probes, partial reports and all E2E-01–22 scenarios passing.
- JSON stdout, optional-configured Slack delivery and Prometheus metrics are MVP outputs. Use existing log aggregation rather than building a new persistence service.
- Document the single-controller restart limitation and diagnostic-pod vantage-point limitations.
- Deliver two Dockerfiles, image build/security workflows, Helm installation modes and reproducible test commands.

## 15. Handoff locations and provenance

The canonical handoff is this `specs/` directory. The earlier proposed `docs/` layout is illustrative; do not maintain duplicate competing PRDs. Read ARCHITECTURE.md, DECISIONS.md, IMPLEMENTATION.md, TESTING.md and AGENTS.md alongside this file.

Source: ChatGPT conversation “Rancher Cluster Status API”, ID `6b1aa80a-ea34-83e8-ab1a-5c3877066f28`, finalized December 13, 2026. Historical remote name: https://github.com/koolhandluke/-cd-snoup ; requested local directory: `/Users/kostasmorfis/git/koolhandluke/cd-snoop`. Do not assume these names establish a configured Git remote. No visibility change, push, commit or implementation is authorized by this handoff-creation task.
