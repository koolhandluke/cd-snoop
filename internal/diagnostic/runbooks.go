// Package diagnostic executes deterministic, read-only connectivity runbooks.
package diagnostic

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/incident"
	"cd-snoop/internal/parsing"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

type Runner struct {
	Registry *cluster.Registry
	Settings config.Diagnostics
	Exec     ExecTransport
}
type task struct {
	name string
	run  func(context.Context) incident.Check
}

func gap(detail string) incident.Check {
	return incident.Check{Outcome: "unavailable", Detail: detail, ExitCode: -1, Perspective: "controller"}
}
func within(observed, base string) bool {
	u, e := url.Parse(observed)
	b, err := url.Parse(base)
	if e != nil || err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	return strings.EqualFold(u.Host, b.Host) && (u.Path == strings.TrimRight(b.Path, "/") || strings.HasPrefix(u.Path, strings.TrimRight(b.Path, "/")+"/"))
}
func (r Runner) Investigate(ctx context.Context, in incident.Incident) (incident.Result, error) {
	result := incident.Result{Limitations: []string{"Probe results do not prove the cause of the original failure.", "Collector pods do not share the failing CD controller's exact network namespace."}}
	if r.Registry == nil || r.Settings.CheckWorkers < 1 || r.Settings.CheckWorkers > 16 {
		return result, fmt.Errorf("invalid diagnostic runner settings")
	}
	if len(in.Observations) == 0 {
		return incident.Result{Partial: true, Reason: "limited_coverage"}, nil
	}
	observation := in.Observations[0]
	switch observation.Workflow {
	case "cluster-connectivity", "rancher-connectivity", "network-connectivity":
	default:
		return incident.Result{Partial: true, Reason: "limited_coverage", Checks: []incident.Check{{Name: "workflow", Outcome: "unsupported", Detail: "workflow not in runbook catalog"}}}, nil
	}
	entry, exists := r.Registry.Resolve(observation.TargetCluster)
	if !exists || observation.TargetCluster == "" {
		result.Partial = true
		result.Reason = "limited_coverage"
		result.Checks = []incident.Check{{Name: "target", Outcome: "unavailable", Detail: "canonical target unresolved"}}
		return result, nil
	}
	directCfg, directAvailable := r.Registry.Connection(entry.ID)
	topology, hasRancher := r.Settings.Rancher[entry.ID]
	var proxy cluster.Entry
	var proxyCfg *rest.Config
	proxyOK := false
	if hasRancher {
		proxy, proxyOK = r.Registry.Resolve(topology.ProxyCluster)
		if proxyOK {
			proxyCfg, proxyOK = r.Registry.Connection(proxy.ID)
			if proxyOK {
				u, err := url.Parse(proxyCfg.Host)
				proxyOK = err == nil && strings.TrimRight(u.Path, "/") == "/k8s/clusters/"+topology.ClusterID
			}
		}
	}
	// Log text cannot extend the allowlist or select credentials for another host.
	if observed := observation.TargetEndpoint; observed != "" && !within(observed, entry.Endpoint) && !(proxyOK && within(observed, proxy.Endpoint)) {
		result.Partial = true
		result.Reason = "limited_coverage"
		result.Checks = []incident.Check{{Name: "target-validation", Outcome: "unavailable", Detail: "observed endpoint not allowlisted"}}
		return result, nil
	}
	var tasks []task
	add := func(name string, f func(context.Context) incident.Check) { tasks = append(tasks, task{name, f}) }
	if directAvailable && entry.IndependentAccess {
		for _, kind := range []string{"dns", "tcp", "tls"} {
			add("direct/"+kind, func(ctx context.Context) incident.Check {
				c := network(ctx, directCfg, kind)
				c.Cluster = entry.ID
				return c
			})
		}
		for _, path := range []string{"/version", "/readyz", "/openapi/v2", "/openapi/v3"} {
			add("direct"+path, func(ctx context.Context) incident.Check {
				c := probe(ctx, directCfg, path, false, r.Settings.MaxResponseBytes)
				c.Cluster = entry.ID
				return c
			})
		}
	} else {
		add("direct-access", func(context.Context) incident.Check { return gap("independent downstream credentials unavailable") })
	}
	if hasRancher && proxyOK {
		for _, path := range []string{"/version", "/openapi/v2", "/openapi/v3"} {
			add("proxy"+path, func(ctx context.Context) incident.Check {
				c := probe(ctx, proxyCfg, path, false, r.Settings.MaxResponseBytes)
				c.Cluster = proxy.ID
				return c
			})
		}
		for _, path := range []string{"/ping", "/v3/clusters/" + topology.ClusterID} {
			add("rancher"+path, func(ctx context.Context) incident.Check {
				c := probe(ctx, proxyCfg, path, true, r.Settings.MaxResponseBytes)
				c.Cluster = proxy.ID
				return c
			})
		}
		add("rancher-server-evidence", func(ctx context.Context) incident.Check {
			return r.podEvidence(ctx, topology.ManagementCluster, topology.ServerNamespace, topology.ServerSelector, in.FirstSeen)
		})
		add("rancher-agent-evidence", func(ctx context.Context) incident.Check {
			return r.podEvidence(ctx, entry.ID, topology.AgentNamespace, topology.AgentSelector, in.FirstSeen)
		})
	} else if hasRancher || observation.ConnectionMode == "rancher-proxy" || observation.Workflow == "rancher-connectivity" {
		add("rancher-topology", func(context.Context) incident.Check { return gap("trusted Rancher proxy topology unavailable") })
	}
	// Network commands use only the trusted configured endpoint, never event text.
	seenLocations := map[string]bool{}
	for _, location := range []string{observation.SourceCluster, entry.ID} {
		if location == "" {
			continue
		}
		if seenLocations[location] {
			continue
		}
		seenLocations[location] = true
		c, ok := r.Registry.Resolve(location)
		cfg, connected := r.Registry.Connection(c.ID)
		if !ok || !connected {
			add("collector/"+location, func(context.Context) incident.Check { return gap("collector cluster credentials unavailable") })
			continue
		}
		endpoint := entry.Endpoint
		if proxyOK && location == observation.SourceCluster {
			endpoint = proxy.Endpoint
		}
		for _, tool := range []string{"dig", "curl", "openssl", "ss", "ip-link", "ip-route", "mtr"} {
			add("collector/"+location+"/"+tool, func(ctx context.Context) incident.Check {
				return collector(ctx, c, cfg, r.Settings, endpoint, tool, r.Exec)
			})
		}
		add("collector/"+location+"/nstat-delta", func(ctx context.Context) incident.Check {
			a := collector(ctx, c, cfg, r.Settings, endpoint, "nstat", r.Exec)
			if a.Outcome != "pass" {
				return a
			}
			timer := time.NewTimer(250 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				a.Outcome = "timeout"
				return a
			case <-timer.C:
			}
			b := collector(ctx, c, cfg, r.Settings, endpoint, "nstat", r.Exec)
			if b.Outcome != "pass" {
				return b
			}
			if a.Pod != b.Pod || a.PodUID != b.PodUID {
				b.Outcome = "unavailable"
				b.Detail = "collector changed between counter samples"
				return b
			}
			before, after := counters(a.Stdout), counters(b.Stdout)
			if len(before) == 0 || len(after) == 0 {
				b.Outcome = "unavailable"
				b.Detail = "TCP counters unavailable"
				return b
			}
			b.Stdout = ""
			for _, name := range []string{"TcpRetransSegs", "TcpOutSegs", "TcpInSegs"} {
				x, xok := before[name]
				y, yok := after[name]
				if !xok || !yok || y < x {
					b.Outcome = "unavailable"
					b.Detail = "TCP counter missing or reset"
					continue
				}
				b.Stdout += fmt.Sprintf("%s_delta=%d\n", name, y-x)
			}
			return b
		})
	}
	result.Checks = make([]incident.Check, len(tasks))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range r.Settings.CheckWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				t := tasks[index]
				if ctx.Err() != nil {
					result.Checks[index] = incident.Check{Name: t.name, Outcome: "skipped", Detail: "investigation deadline or shutdown"}
					continue
				}
				result.Checks[index] = incident.RunCheck(ctx, r.Settings.CommandTimeout.Value(), t.name, func(ctx context.Context) (incident.Check, error) { return safeTask(ctx, t.run), nil })
			}
		}()
	}
	for i := range tasks {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	for _, c := range result.Checks {
		switch c.Outcome {
		case "timeout", "unavailable", "unsupported", "skipped":
			result.Partial = true
		}
	}
	if result.Partial {
		result.Reason = "limited_coverage"
	}
	result.Classification = classify(result.Checks)
	return result, nil
}
func counters(s string) map[string]uint64 {
	m := map[string]uint64{}
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) > 1 {
			if n, err := strconv.ParseUint(f[1], 10, 64); err == nil {
				m[f[0]] = n
			}
		}
	}
	return m
}
func classify(checks []incident.Check) string {
	states := map[string]incident.Check{}
	for _, c := range checks {
		states[c.Name] = c
	}
	direct, proxy, management := states["direct/openapi/v2"], states["proxy/openapi/v2"], states["rancher/ping"]
	failed := func(c incident.Check) bool {
		return (c.Outcome == "fail" || c.Outcome == "timeout") && c.StatusCode != 401 && c.StatusCode != 403
	}
	if direct.Outcome == "pass" && failed(proxy) && management.Outcome == "pass" {
		return "suspected_proxy_or_tunnel"
	}
	if failed(direct) && failed(proxy) {
		return "suspected_downstream_or_shared_network"
	}
	if direct.Outcome == "pass" && failed(management) {
		return "suspected_rancher_or_upstream_network"
	}
	if states["direct/version"].Outcome == "pass" && (failed(direct) || failed(states["direct/openapi/v3"])) {
		return "suspected_transfer_proxy_or_schema"
	}
	if direct.Outcome == "pass" && (proxy.Name == "" || proxy.Outcome == "pass") {
		return "transient_or_inconclusive"
	}
	return "inconclusive"
}
func (r Runner) podEvidence(ctx context.Context, id, namespace, selector string, since time.Time) incident.Check {
	c := incident.Check{Outcome: "unavailable", Cluster: id, Namespace: namespace, Perspective: "kubernetes-pod-evidence", ExitCode: -1}
	e, ok := r.Registry.Resolve(id)
	if !ok {
		c.Detail = "evidence cluster unavailable"
		return c
	}
	pods, err := e.Client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: 3})
	if err != nil || len(pods.Items) == 0 {
		c.Detail = "component pods unavailable"
		return c
	}
	p := pods.Items[0]
	c.Pod = p.Name
	c.PodUID = string(p.UID)
	c.Node = p.Spec.NodeName
	if len(p.Spec.Containers) == 0 {
		return c
	}
	c.Container = p.Spec.Containers[0].Name
	restarts := int32(0)
	for _, status := range p.Status.ContainerStatuses {
		restarts += status.RestartCount
	}
	c.Detail = fmt.Sprintf("phase=%s ready=%t restarts=%d sampled_pods=%d", p.Status.Phase, podReady(p), restarts, len(pods.Items))
	tail := int64(100)
	timestamp := metav1.NewTime(since.Add(-time.Minute))
	body, err := e.Client.CoreV1().Pods(namespace).GetLogs(p.Name, &corev1.PodLogOptions{Container: c.Container, Timestamps: true, TailLines: &tail, SinceTime: &timestamp}).Stream(ctx)
	if err != nil {
		c.Detail += "; component logs unavailable"
		return c
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, int64(r.Settings.MaxOutputBytes)+1))
	c.Stdout = parsing.Redact(string(data[:min(len(data), r.Settings.MaxOutputBytes)]))
	if err != nil || len(data) > r.Settings.MaxOutputBytes {
		c.Detail += "; log evidence incomplete"
		return c
	}
	c.Outcome = "pass"
	if !podReady(p) {
		c.Outcome = "fail"
	}
	return c
}
func podReady(p corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func safeTask(ctx context.Context, f func(context.Context) incident.Check) (c incident.Check) {
	defer func() {
		if recover() != nil {
			c = gap("diagnostic check panic")
		}
	}()
	return f(ctx)
}
