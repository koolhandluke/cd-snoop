// Package config loads non-secret operational settings from a mounted YAML file.
package config

import (
	"bytes"
	"cd-snoop/internal/matcher"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/yaml"
)

type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string")
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration")
	}
	*d = Duration(v)
	return nil
}
func (d Duration) Value() time.Duration { return time.Duration(d) }

type Config struct {
	Controller  Controller     `json:"controller"`
	Clusters    Clusters       `json:"clusters"`
	Sources     []Source       `json:"sources"`
	Watcher     Watcher        `json:"watcher"`
	Rules       []matcher.Rule `json:"rules"`
	RulesFile   string         `json:"rulesFile"`
	Parsing     Parsing        `json:"parsing"`
	Diagnostics Diagnostics    `json:"diagnostics"`
	Reporting   Reporting      `json:"reporting"`
}
type Toggle struct {
	Enabled bool `json:"enabled"`
}
type Slack struct {
	Enabled     bool   `json:"enabled"`
	WebhookFile string `json:"webhookFile"`
}
type Prometheus struct {
	Enabled       bool   `json:"enabled"`
	ListenAddress string `json:"listenAddress"`
}
type Reporting struct {
	JSON            Toggle     `json:"json"`
	Slack           Slack      `json:"slack"`
	Prometheus      Prometheus `json:"prometheus"`
	QueueSize       int        `json:"queueSize"`
	MaxReportBytes  int        `json:"maxReportBytes"`
	DeliveryTimeout Duration   `json:"deliveryTimeout"`
}
type Rancher struct {
	ProxyCluster      string `json:"proxyCluster"`
	ClusterID         string `json:"clusterID"`
	ManagementCluster string `json:"managementCluster"`
	ServerNamespace   string `json:"serverNamespace"`
	ServerSelector    string `json:"serverSelector"`
	AgentNamespace    string `json:"agentNamespace"`
	AgentSelector     string `json:"agentSelector"`
}
type Diagnostics struct {
	Namespace        string             `json:"namespace"`
	PodSelector      string             `json:"podSelector"`
	Container        string             `json:"container"`
	CommandTimeout   Duration           `json:"commandTimeout"`
	CheckWorkers     int                `json:"checkWorkers"`
	MaxOutputBytes   int                `json:"maxOutputBytes"`
	MaxResponseBytes int64              `json:"maxResponseBytes"`
	Rancher          map[string]Rancher `json:"rancher"`
}
type Parsing struct {
	MaxStreams  int      `json:"maxStreams"`
	MaxBytes    int      `json:"maxBytes"`
	MaxLines    int      `json:"maxLines"`
	IdleTimeout Duration `json:"idleTimeout"`
}
type Controller struct {
	MaxIncidents         int      `json:"maxIncidents"`
	MaxObservations      int      `json:"maxObservations"`
	MaxEvidenceBytes     int      `json:"maxEvidenceBytes"`
	Workers              int      `json:"workers"`
	QueueSize            int      `json:"queueSize"`
	InvestigationTimeout Duration `json:"investigationTimeout"`
	CorrelationWindow    Duration `json:"correlationWindow"`
	IncidentRetention    Duration `json:"incidentRetention"`
}
type Identity struct {
	Aliases []string `json:"aliases"`
	// IndependentAccess is an operator assertion, not automatically verified topology.
	IndependentAccess bool `json:"independentAccess"`
}
type Clusters struct {
	KubeconfigDirectory string              `json:"kubeconfigDirectory"`
	RescanInterval      Duration            `json:"rescanInterval"`
	Identities          map[string]Identity `json:"identities"`
}
type Source struct {
	Name       string   `json:"name"`
	Cluster    string   `json:"cluster"`
	Namespace  string   `json:"namespace"`
	Selector   string   `json:"selector"`
	Parser     string   `json:"parser"`
	Containers []string `json:"containers"`
}
type Watcher struct {
	SyncTimeout      Duration `json:"syncTimeout"`
	RetryMin         Duration `json:"retryMin"`
	RetryMax         Duration `json:"retryMax"`
	MaxStreams       int      `json:"maxStreams"`
	MaxLineBytes     int      `json:"maxLineBytes"`
	ReplayLimit      int      `json:"replayLimit"`
	InitialTailLines int64    `json:"initialTailLines"`
}

func Defaults() Config {
	return Config{
		Reporting:   Reporting{JSON: Toggle{true}, Prometheus: Prometheus{true, "127.0.0.1:9090"}, QueueSize: 64, MaxReportBytes: 65536, DeliveryTimeout: Duration(10 * time.Second)},
		Diagnostics: Diagnostics{Namespace: "cd-snoop", PodSelector: "app=cd-snoop-network-tools", Container: "network-tools", CommandTimeout: Duration(20 * time.Second), CheckWorkers: 4, MaxOutputBytes: 16384, MaxResponseBytes: 32 * 1024 * 1024},
		Parsing:     Parsing{1000, 65536, 64, Duration(2 * time.Second)},
		Controller:  Controller{Workers: 10, QueueSize: 1000, InvestigationTimeout: Duration(time.Minute), CorrelationWindow: Duration(time.Minute), IncidentRetention: Duration(30 * time.Minute), MaxIncidents: 1000, MaxObservations: 128, MaxEvidenceBytes: 65536},
		Clusters:    Clusters{RescanInterval: Duration(10 * time.Minute)},
		Watcher:     Watcher{Duration(30 * time.Second), Duration(time.Second), Duration(30 * time.Second), 100, 64 * 1024, 4096, 100},
	}
}
func Load(path string) (Config, error) {
	c := Defaults()
	b, err := os.ReadFile(path)
	if err != nil {
		return c, fmt.Errorf("read configuration: %w", err)
	}
	j, err := yaml.YAMLToJSONStrict(b)
	if err != nil {
		return c, fmt.Errorf("invalid YAML configuration")
	}
	dec := json.NewDecoder(bytes.NewReader(j))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&c); err != nil {
		return c, fmt.Errorf("invalid configuration schema: %w", err)
	}
	if c.RulesFile != "" {
		if len(c.Rules) > 0 {
			return c, fmt.Errorf("use either rules or rulesFile")
		}
		rulePath := c.RulesFile
		if !filepath.IsAbs(rulePath) {
			rulePath = filepath.Join(filepath.Dir(path), rulePath)
		}
		data, err := os.ReadFile(rulePath)
		if err != nil {
			return c, fmt.Errorf("cannot read rules file")
		}
		j, err := yaml.YAMLToJSONStrict(data)
		if err != nil {
			return c, fmt.Errorf("invalid rules YAML")
		}
		var file struct {
			Rules []matcher.Rule `json:"rules"`
		}
		d := json.NewDecoder(bytes.NewReader(j))
		d.DisallowUnknownFields()
		if err := d.Decode(&file); err != nil {
			return c, fmt.Errorf("invalid rules schema")
		}
		c.Rules = file.Rules
	}
	return c, c.Validate()
}
func (c Config) Validate() error {
	if c.Clusters.KubeconfigDirectory == "" || c.Clusters.RescanInterval <= 0 {
		return fmt.Errorf("clusters requires kubeconfigDirectory and positive rescanInterval")
	}
	if c.Controller.MaxIncidents <= 0 || c.Controller.MaxObservations <= 0 || c.Controller.MaxEvidenceBytes <= 0 {
		return fmt.Errorf("incident limits must be positive")
	}
	if c.Controller.Workers <= 0 || c.Controller.QueueSize <= 0 || c.Controller.InvestigationTimeout <= 0 || c.Controller.CorrelationWindow <= 0 || c.Controller.IncidentRetention <= 0 {
		return fmt.Errorf("controller limits must be positive")
	}
	report := c.Reporting
	if report.QueueSize < 1 || report.MaxReportBytes < 1024 || report.MaxReportBytes > 1024*1024 || report.DeliveryTimeout <= 0 {
		return fmt.Errorf("invalid reporting limits")
	}
	if report.Slack.Enabled && report.Slack.WebhookFile == "" {
		return fmt.Errorf("Slack requires a Secret-mounted webhookFile")
	}
	if report.Prometheus.Enabled {
		if _, _, err := net.SplitHostPort(report.Prometheus.ListenAddress); err != nil {
			return fmt.Errorf("invalid metrics listenAddress")
		}
	}
	d := c.Diagnostics
	if d.Namespace == "" || d.PodSelector == "" || d.Container == "" || d.CommandTimeout <= 0 || d.CheckWorkers < 1 || d.CheckWorkers > 16 || d.MaxOutputBytes < 1024 || d.MaxOutputBytes > 1024*1024 || d.MaxResponseBytes < 1 || d.MaxResponseBytes > 256*1024*1024 {
		return fmt.Errorf("invalid diagnostics limits")
	}
	if _, err := labels.Parse(d.PodSelector); err != nil {
		return fmt.Errorf("invalid diagnostic pod selector")
	}
	for target, r := range d.Rancher {
		if target == "" || r.ProxyCluster == "" || !regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`).MatchString(r.ClusterID) || r.ManagementCluster == "" || r.ServerNamespace == "" || r.AgentNamespace == "" || r.ServerSelector == "" || r.AgentSelector == "" {
			return fmt.Errorf("invalid Rancher topology")
		}
		for _, selector := range []string{r.ServerSelector, r.AgentSelector} {
			if _, err := labels.Parse(selector); err != nil {
				return fmt.Errorf("invalid Rancher selector")
			}
		}
	}
	p := c.Parsing
	if p.MaxStreams <= 0 || p.MaxBytes < 1024 || p.MaxBytes > 1024*1024 || p.MaxLines <= 0 || p.IdleTimeout <= 0 {
		return fmt.Errorf("invalid parsing limits")
	}
	ruleNames := map[string]bool{}
	for _, r := range c.Rules {
		if r.Name == "" || ruleNames[r.Name] || r.Category == "" || r.Workflow == "" || len(r.MatchAll)+len(r.MatchAny) == 0 {
			return fmt.Errorf("rules require unique name, category, workflow and patterns")
		}
		ruleNames[r.Name] = true
		for _, patterns := range [][]string{r.MatchAll, r.MatchAny} {
			for _, pattern := range patterns {
				if strings.TrimSpace(pattern) == "" {
					return fmt.Errorf("rule patterns must not be blank")
				}
			}
		}
	}
	w := c.Watcher
	if w.SyncTimeout <= 0 || w.RetryMin <= 0 || w.RetryMax < w.RetryMin || w.MaxStreams <= 0 || w.MaxLineBytes < 1024 || w.MaxLineBytes > 1024*1024 || w.ReplayLimit <= 0 || w.InitialTailLines <= 0 {
		return fmt.Errorf("invalid watcher limits")
	}
	if len(c.Sources) == 0 {
		return fmt.Errorf("at least one source is required")
	}
	names := map[string]bool{}
	for _, s := range c.Sources {
		if s.Name == "" || s.Cluster == "" || s.Namespace == "" || s.Selector == "" || names[s.Name] {
			return fmt.Errorf("source requires unique name, cluster, namespace and selector")
		}
		names[s.Name] = true
		if _, err := labels.Parse(s.Selector); err != nil {
			return fmt.Errorf("invalid source label selector")
		}
		if s.Parser != "spinnaker" && s.Parser != "argocd" {
			return fmt.Errorf("source parser must be spinnaker or argocd")
		}
		seen := map[string]bool{}
		for _, name := range s.Containers {
			if name == "" || seen[name] {
				return fmt.Errorf("invalid source containers")
			}
			seen[name] = true
		}
	}
	aliases := map[string]string{}
	for id := range c.Clusters.Identities {
		if id == "" {
			return fmt.Errorf("empty canonical cluster ID")
		}
		aliases[id] = id
	}
	for id, identity := range c.Clusters.Identities {
		for _, a := range identity.Aliases {
			if a == "" {
				return fmt.Errorf("empty cluster alias")
			}
			if prev, ok := aliases[a]; ok && prev != id {
				return fmt.Errorf("ambiguous cluster alias")
			}
			aliases[a] = id
		}
	}
	return nil
}
