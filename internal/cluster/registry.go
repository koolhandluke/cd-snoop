// Package cluster maintains canonical Kubernetes clients from Secret-mounted kubeconfigs.
package cluster

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"cd-snoop/internal/config"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type Entry struct {
	ID                string
	Revision          [32]byte
	Client            kubernetes.Interface
	Endpoint          string
	IndependentAccess bool
}
type Factory func(*rest.Config) (kubernetes.Interface, error)
type Registry struct {
	scanMu   sync.Mutex
	configs  map[string]*rest.Config
	mu       sync.RWMutex
	entries  map[string]Entry
	aliases  map[string]string
	settings config.Clusters
	factory  Factory
}

func New(settings config.Clusters, factory Factory) *Registry {
	if factory == nil {
		factory = func(c *rest.Config) (kubernetes.Interface, error) { return kubernetes.NewForConfig(c) }
	}
	// Own the identity configuration to prevent mutation after construction.
	identities := make(map[string]config.Identity, len(settings.Identities))
	for id, v := range settings.Identities {
		v.Aliases = append([]string(nil), v.Aliases...)
		identities[id] = v
	}
	settings.Identities = identities
	return &Registry{settings: settings, factory: factory, configs: map[string]*rest.Config{}, entries: map[string]Entry{}, aliases: map[string]string{}}
}
func (r *Registry) Snapshot() map[string]Entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entries := make(map[string]Entry, len(r.entries))
	for id, e := range r.entries {
		entries[id] = e
	}
	return entries
}
func (r *Registry) Resolve(alias string) (Entry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	id, ok := r.aliases[alias]
	if !ok {
		return Entry{}, false
	}
	e, ok := r.entries[id]
	return e, ok
}

// Rescan atomically replaces a validated snapshot. A broken file retains the last
// good snapshot; an actually removed file removes its client. No credentials or
// parser errors (which can contain secrets) are returned to logs.
func (r *Registry) Rescan() error {
	r.scanMu.Lock()
	defer r.scanMu.Unlock()
	files, err := os.ReadDir(r.settings.KubeconfigDirectory)
	if err != nil {
		return fmt.Errorf("cannot read kubeconfig directory")
	}
	old := r.Snapshot()
	configs := map[string]*rest.Config{}
	next := map[string]Entry{}
	aliases := map[string]string{}
	for _, f := range files {
		name := f.Name()
		if strings.HasPrefix(name, ".") || f.IsDir() {
			continue
		}
		ext := filepath.Ext(name)
		if ext != ".yaml" && ext != ".yml" && ext != ".conf" {
			continue
		}
		id := strings.TrimSuffix(name, ext)
		if id == "" {
			return fmt.Errorf("empty kubeconfig identity")
		}
		if _, exists := next[id]; exists {
			return fmt.Errorf("duplicate kubeconfig identity")
		}
		data, err := os.ReadFile(filepath.Join(r.settings.KubeconfigDirectory, name))
		if err != nil {
			return fmt.Errorf("cannot read kubeconfig file")
		}
		rev := sha256.Sum256(data)
		if e, ok := old[id]; ok && e.Revision == rev {
			next[id] = e
			r.mu.RLock()
			configs[id] = r.configs[id]
			r.mu.RUnlock()
			continue
		}
		raw, err := clientcmd.Load(data)
		if err != nil {
			return fmt.Errorf("invalid kubeconfig")
		}
		// Require self-contained configs so file hashes capture all credential changes,
		// and prevent executing plugins supplied in untrusted kubeconfig files.
		for _, a := range raw.AuthInfos {
			if a.Exec != nil || a.AuthProvider != nil || a.TokenFile != "" || a.ClientCertificate != "" || a.ClientKey != "" {
				return fmt.Errorf("kubeconfig must use embedded credentials without plugins")
			}
		}
		for _, c := range raw.Clusters {
			if c.CertificateAuthority != "" || c.ProxyURL != "" {
				return fmt.Errorf("kubeconfig must embed CA data and omit proxy-url")
			}
		}
		rc, err := clientcmd.NewDefaultClientConfig(*raw, &clientcmd.ConfigOverrides{}).ClientConfig()
		if err != nil {
			return fmt.Errorf("invalid kubeconfig context")
		}
		u, err := url.Parse(rc.Host)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("kubeconfig requires a valid HTTPS endpoint")
		}
		independent := r.settings.Identities[id].IndependentAccess
		if independent && strings.Contains(u.Path, "/k8s/clusters/") {
			return fmt.Errorf("independent endpoint cannot use a Rancher proxy path")
		}
		rc.UserAgent = "cd-snoop"
		rc.QPS = 10
		rc.Burst = 20
		// Do not use a global HTTP timeout: informer watches and log streams are long-lived.
		client, err := r.factory(rc)
		if err != nil {
			return fmt.Errorf("cannot construct Kubernetes client")
		}
		configs[id] = rest.CopyConfig(rc)
		next[id] = Entry{ID: id, Revision: rev, Client: client, Endpoint: rc.Host, IndependentAccess: independent}
	}
	for id := range next {
		aliases[id] = id
	}
	for id, identity := range r.settings.Identities {
		for _, alias := range identity.Aliases {
			if alias == "" {
				return fmt.Errorf("empty cluster alias")
			}
			if owner, ok := aliases[alias]; ok && owner != id {
				return fmt.Errorf("ambiguous cluster alias")
			}
			aliases[alias] = id
		}
	}
	r.mu.Lock()
	r.entries = next
	r.configs = configs
	r.aliases = aliases
	r.mu.Unlock()
	return nil
}

// Run periodically rescans. Call Rescan before Run to validate startup settings.
func (r *Registry) Run(ctx context.Context, logger *slog.Logger) {
	t := time.NewTicker(r.settings.RescanInterval.Value())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.Rescan(); err != nil {
				logger.Warn("cluster rescan rejected; retaining previous snapshot", "reason", err.Error())
			}
		}
	}
}

// Connection returns a private copy for authenticated probes and pods/exec. Never
// log this value. Secret-bearing configs stay outside public registry snapshots.
func (r *Registry) Connection(id string) (*rest.Config, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c, ok := r.configs[id]
	if !ok {
		return nil, false
	}
	n := rest.CopyConfig(c)
	n.CAData = append([]byte(nil), c.CAData...)
	n.CertData = append([]byte(nil), c.CertData...)
	n.KeyData = append([]byte(nil), c.KeyData...)
	return n, true
}
