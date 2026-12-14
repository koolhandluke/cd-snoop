# CD Snoop architecture

## Execution flow

Spinnaker Clouddriver and Argo CD application-controller logs → informer-managed streams → platform parsers → contextual matcher → normalized events → incident correlation → bounded dispatch → deterministic runbooks → executors → evidence classification → JSON, Slack and Prometheus.

One Go controller replica runs in the CD management cluster. Pre-deploy one network-tools collector in each relevant cluster. Use client-go pods/exec with allowlisted argument arrays; do not introduce a remote command server. Standard collectors are restricted pods. Optional P1 node DaemonSets require separate security profiles using the same image.

## Modules and contracts

| Boundary | Responsibility |
|---|---|
| config | Validate YAML sources, rules, topology, limits and reporting settings |
| cluster registry | Canonical IDs, aliases, kubeconfig clients, health, rescan, rotation |
| watcher | Namespace/selector discovery, pod/container stream lifecycle, retry and replay |
| adapters | Spinnaker and Argo parsers with identical normalized output |
| matcher | Contextual categories, matchAll/matchAny and workflow selection |
| correlation | Atomic incident lookup/create/update and TTL cleanup |
| dispatch | Bounded queue and workers with cancellation and timeout handling |
| investigation | Deterministic workflow orchestration and partial results |
| executor | Direct HTTP/Kubernetes probes and collector pod exec |
| reporter | Sanitized JSON, Slack and bounded-cardinality Prometheus metrics |

Retain EventSource.Run(ctx, events), Investigator.Investigate(ctx, event), Executor.Execute(ctx, target, check), and Reporter.Report(ctx, report) as small behavioral seams; exact Go signatures may evolve with tests.

DiagnosticEvent carries ID, timestamp, source/component, source cluster/namespace/pod/node, canonical target cluster, endpoint, connection mode, application/execution ID, category, sanitized error and workflow. Connection modes: rancher-proxy, direct, in-cluster, agent, unknown. Unresolved identity must remain explicit rather than assigning the wrong target.

CheckResult includes check ID, execution cluster/namespace/pod/node/container, start/end/duration, exit code, bounded sanitized stdout/stderr, HTTP status, resolved IP, timings, transfer bytes and outcome. Distinguish fail, timeout, unavailable, unsupported and skipped. Reports retain trigger evidence, correlated observations, affected platforms, checks, coverage gaps, suspected cause, confidence and next actions.

## State and scheduling

Proposed lifecycle: queued → investigating → completed or partial → expired. First matching event creates and queues an incident immediately, without waiting for the correlation window. Related observations update the same incident while its investigation continues. Suggested initial key: target cluster / connection path / category. Keep different paths separate. Synchronize creation to prevent duplicate runs; bound retained observations, incidents and buffers. Expose overflow rather than silently losing work. Use contexts for per-check and overall deadlines; always release worker capacity.

Initial configurable values from the PRD: 10 workers, queue 1000, investigation 60s, command 20s, correlation 60s, completed-incident retention 30m, kubeconfig rescan 10m. These are proposed defaults, not measured performance guarantees.

Single replica avoids divergent in-memory incident stores. Controller restart loses active state; monitoring restarts and emitted JSON survives only through external log aggregation. Do not imply durable recovery.

## Registry and topology

Secret-mounted kubeconfigs feed a canonical client registry. Map Spinnaker account names, Argo destination URLs and Rancher IDs explicitly. Rescan additions/removals/rotations, replace clients safely, stop obsolete watchers and reconnect with bounded backoff. Do not execute arbitrary kubeconfig plugins unless explicitly trusted by deployment policy.

Run direct control-plane checks with independent credentials and endpoints, not a Rancher-proxied kubeconfig. Report limited coverage if independent access is unavailable. Direct controller HTTP probes and collector-side probes have distinct vantage points and must be labeled.

## Runbooks and classification

API: DNS, TCP, TLS, /version, /readyz, /openapi/v2, /openapi/v3, status, size and phase timings.
Rancher: /ping, /v3/clusters/ID, proxied Kubernetes endpoints versus independent direct endpoints, server pod health/logs and agent logs/restarts/tunnel reconnects.
Network: curl, dig, openssl, ss, nstat, mtr and ip. Permissions or missing kernel support produce coverage limitations. P1 ethtool/conntrack/tracepath and P2 packet captures are deferred as specified in PRD.md. Sample cumulative counters twice and use deltas.

Management healthy + proxy failing + direct healthy suggests proxy/tunnel trouble; both direct and proxy failing suggests downstream/shared path. Small responses healthy and OpenAPI failing suggests transfer/proxy/schema issues. Passing later probes means transient or inconclusive evidence, never proof of the original root cause.

## Deployment and security

Exactly two product images: unprivileged Go controller and internally built minimal network-tools. Use approved bases/packages, internal publication, production digest pinning, SBOM, vulnerability scan and signatures. Netshoot is tool-selection reference only.

Helm supports controller-only, collector-only and combined deployment. ConfigMaps contain operational YAML; Secrets contain credentials. Scope pods/exec to isolated diagnostic namespaces: RBAC cannot enforce command allowlists, so the controller must enforce them. Validate destinations, redact sensitive fields and bound outputs. Elevated test-only fault injectors must not change production security defaults.

See PRD.md for the proposed repository layout; use specs/ as the canonical handoff path. Inspect the existing operator before choosing concrete packages and dependencies.
