package watcher

import (
	"context"
	"log/slog"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
)

type runningSource struct {
	revision [32]byte
	cancel   context.CancelFunc
	done     chan struct{}
}

// Manager reconciles sources against registry additions, removals and rotations.
// Each source owns its retry loop; one inaccessible cluster cannot block others.
type Manager struct {
	OnNotice func(string)
	Registry *cluster.Registry
	Sources  []config.Source
	Limits   config.Watcher
	Open     OpenLogs
	Sink     Sink
	Logger   *slog.Logger
}

func (m Manager) Run(ctx context.Context) {
	if m.Logger == nil {
		m.Logger = slog.Default()
	}
	active := map[string]runningSource{}
	defer func() {
		for _, s := range active {
			s.cancel()
		}
		for _, s := range active {
			<-s.done
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		for _, source := range m.Sources {
			entry, exists := m.Registry.Resolve(source.Cluster)
			current, running := active[source.Name]
			if running && (!exists || current.revision != entry.Revision) {
				current.cancel()
				<-current.done
				delete(active, source.Name)
				running = false
			}
			if !exists || running {
				continue
			}
			sourceCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			active[source.Name] = runningSource{entry.Revision, cancel, done}
			go func() {
				defer close(done)
				delay := m.Limits.RetryMin.Value()
				for sourceCtx.Err() == nil {
					err := (Source{Config: source, Limits: m.Limits, Entry: entry, Open: m.Open, Sink: m.Sink, Logger: m.Logger, OnNotice: m.OnNotice}).Run(sourceCtx)
					if sourceCtx.Err() != nil {
						return
					}
					if err != nil {
						m.Logger.Warn("source restarting after discovery failure", "source", source.Name)
					}
					timer := time.NewTimer(delay)
					select {
					case <-sourceCtx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
					delay = min(delay*2, m.Limits.RetryMax.Value())
				}
			}()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
