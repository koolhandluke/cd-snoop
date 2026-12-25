// Package watcher discovers selected pods and manages bounded, reconnecting log streams.
package watcher

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/models"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
)

type Source struct {
	OnNotice func(string)
	Config   config.Source
	Limits   config.Watcher
	Entry    cluster.Entry
	Open     OpenLogs
	Sink     Sink
	Logger   *slog.Logger
}
type activeStream struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Run owns the informer and all streams, returning only after shutdown completes.
func (s Source) Run(ctx context.Context) error {
	if s.Open == nil {
		s.Open = KubernetesLogs
	}
	if s.Logger == nil {
		s.Logger = slog.Default()
	}
	if s.Sink == nil {
		return fmt.Errorf("log sink is required")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	factory := informers.NewSharedInformerFactoryWithOptions(s.Entry.Client, 0, informers.WithNamespace(s.Config.Namespace), informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = s.Config.Selector }))
	informer := factory.Core().V1().Pods().Informer()
	changed := make(chan struct{}, 1)
	if err := informer.SetWatchErrorHandler(func(_ *cache.Reflector, _ error) { s.Logger.Warn("pod watch interrupted", "source", s.Config.Name) }); err != nil {
		return err
	}
	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: func(any) { notify(changed) }, UpdateFunc: func(any, any) { notify(changed) }, DeleteFunc: func(any) { notify(changed) }})
	if err != nil {
		return fmt.Errorf("register pod handlers: %w", err)
	}
	factory.Start(ctx.Done())
	defer factory.Shutdown()
	syncCtx, stop := context.WithTimeout(ctx, s.Limits.SyncTimeout.Value())
	synced := cache.WaitForCacheSync(syncCtx.Done(), informer.HasSynced)
	stop()
	if !synced {
		cancel()
		return fmt.Errorf("pod cache sync failed")
	}
	active := map[string]activeStream{}
	defer func() {
		cancel()
		for _, a := range active {
			a.cancel()
		}
		for _, a := range active {
			<-a.done
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		pods, err := factory.Core().V1().Pods().Lister().List(labels.Everything())
		if err != nil {
			return fmt.Errorf("list cached pods: %w", err)
		}
		desired := map[string]models.LogRecord{}
		for _, p := range pods {
			if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				continue
			}
			for _, cs := range p.Status.ContainerStatuses {
				if cs.State.Running == nil || !selected(s.Config.Containers, cs.Name) {
					continue
				}
				key := string(p.UID) + "/" + cs.Name + "/" + strconv.Itoa(int(cs.RestartCount))
				desired[key] = models.LogRecord{StreamID: key, Source: s.Config.Name, Parser: s.Config.Parser, Cluster: s.Entry.ID, Namespace: p.Namespace, Pod: p.Name, PodUID: string(p.UID), Node: p.Spec.NodeName, Container: cs.Name}
			}
		}
		for key, a := range active {
			if _, ok := desired[key]; !ok {
				a.cancel()
				<-a.done
				delete(active, key)
			}
		}
		keys := make([]string, 0, len(desired))
		for key := range desired {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		if len(desired) > s.Limits.MaxStreams {
			s.Logger.Warn("source stream capacity exceeded", "source", s.Config.Name, "desired", len(desired), "limit", s.Limits.MaxStreams)
		}
		for _, key := range keys {
			if _, exists := active[key]; exists || len(active) >= s.Limits.MaxStreams {
				continue
			}
			base := desired[key]
			streamCtx, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			active[key] = activeStream{stop, done}
			go func() {
				defer close(done)
				tail(streamCtx, s.Entry.Client, base, s.Limits, s.Open, s.Sink, func(state string) {
					if s.OnNotice != nil {
						s.OnNotice(state)
					}
					if state == "oversize_line_discarded" || state == "invalid_timestamp_discarded" || state == "replay_capacity_exceeded" || state == "stream_reconnecting" {
						s.Logger.Warn(state, "source", s.Config.Name, "pod", base.Pod, "container", base.Container)
					} else {
						s.Logger.Debug(state, "source", s.Config.Name, "pod", base.Pod, "container", base.Container)
					}
				})
			}()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		case <-ticker.C:
		}
	}
}
func selected(containers []string, name string) bool {
	if len(containers) == 0 {
		return true
	}
	for _, c := range containers {
		if c == name {
			return true
		}
	}
	return false
}
