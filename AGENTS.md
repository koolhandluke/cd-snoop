# CD Snoop implementation guidance

## Repository discovery

This file is delivered in specs/AGENTS.md. Before implementation, copy it to the repository root as AGENTS.md, or link the root AGENTS.md to specs/AGENTS.md. Prefer a physical root copy when tooling does not follow links. If a root AGENTS.md already exists, merge this guidance without overwriting its applicable instructions. This handoff task intentionally creates no root file. Paths below are repository-relative regardless of this file's location.

## Source of truth

Read specs/PRD.md, specs/ARCHITECTURE.md, specs/DECISIONS.md, specs/IMPLEMENTATION.md and specs/TESTING.md. The PRD governs product behavior; approved decisions govern implementation choices. Record deviations explicitly rather than silently weakening requirements. Preserve the provenance/truncation note.

## Implementation constraints

- Use Go, client-go, Helm and GitHub Actions. Keep Spinnaker and Argo CD equally supported from MVP.
- Tail Kubernetes logs directly; require no pipeline stages, application manifest edits or CD platform changes.
- Inspect https://github.com/koolhandluke/k8s-deploy-monitor-operator or the local sibling repository before adapting cluster registry, informer, worker, investigator and reporter patterns. Record actual review evidence. Do not copy rollout hashing, trailing-edge debounce or superseding cancellation.
- Trigger on the first matching error. Correlate later events into in-memory incidents without cancelling active investigations.
- Use Secret-mounted kubeconfigs, canonical identity/alias mapping, registry rescans and credential rotation. Independent downstream probes must bypass Rancher.
- Use YAML ConfigMaps for operational configuration; keep credentials separate.
- Build exactly two internal product images: cd-snoop and cd-snoop-network-tools. Netshoot is a reference, never the deployed tools image.
- Pre-deploy collectors; discover ready pods and execute allowlisted argument arrays via pods/exec. No arbitrary shell execution derived from logs. Restrict destinations and evidence sizes.
- Keep controller non-root, RBAC least privilege and collectors isolated. RBAC cannot enforce exec command allowlists.
- Report actual execution location and coverage gaps. Separate observations from suspected causes; later healthy probes cannot explain earlier failures conclusively.
- Emit sanitized JSON, configured Slack and Prometheus; generate partial reports on unavailable/failed checks.
- Keep durable persistence, AI, remediation and elevated node diagnostics outside MVP.

## Validation and progress

Implement mandatory two-cluster KIND with simulators, actual collectors, isolated fault injection and every E2E-01–22 case. Test both adapters, race safety, failures, redaction and independent probe paths. Real-platform tests are optional; EKS diagnostics need real EKS validation before production.

Use meaningful tests for each feature. Run the phase-appropriate build, unit, race, integration, lint and KIND checks. Record commands, outcomes and blockers in specs/IMPLEMENTATION.md. Do not claim tests passed without running them.

## Workspace and Git boundaries

Preserve user files and unrelated changes. Confirm the configured repository remote: the historical remote name -cd-snoup differs from the local directory cd-snoop. The approved visibility policy is private; this does not authorize visibility changes. Do not push, publish, change visibility or commit as part of handoff creation. Later implementation must follow its active user authorization.
