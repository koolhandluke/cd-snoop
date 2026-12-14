package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/models"
	"cd-snoop/internal/parsing"
	"cd-snoop/internal/watcher"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	path := flag.String("config", "config/cd-snoop.yaml", "operational YAML configuration")
	check := flag.Bool("check-config", false, "validate operational configuration without connecting")
	flag.Parse()
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if *check {
		fmt.Println("configuration valid")
		return nil
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(logger)
	registry := cluster.New(cfg.Clusters, nil)
	if err := registry.Rescan(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var records atomic.Uint64

	var observations, updates atomic.Uint64
	processor := parsing.New(cfg.Parsing, cfg.Rules, func(alias string) (string, bool) { e, ok := registry.Resolve(alias); return e.ID, ok }, func(e models.ParsedEvent) {
		if e.Update {
			updates.Add(1)
		} else {
			observations.Add(1)
		}
		// Events remain internal until the incident/reporting layer is implemented.
	}, func(state string) { logger.Warn(state) })
	manager := watcher.Manager{Registry: registry, Sources: cfg.Sources, Limits: cfg.Watcher, Logger: logger, Sink: func(ctx context.Context, r models.LogRecord) error {
		if err := processor.Push(ctx, r); err != nil {
			return err
		}
		records.Add(1)
		return nil
	}}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); registry.Run(ctx, logger) }()
	go func() { defer wg.Done(); manager.Run(ctx) }()
	logger.Info("log parsing started; incident investigation is not implemented", "clusters", len(registry.Snapshot()), "sources", len(cfg.Sources), "rules", len(cfg.Rules))
	expiry := time.NewTicker(200 * time.Millisecond)
	defer expiry.Stop()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			processor.Flush()
			logger.Info("monitor stopped", "records_received", records.Load(), "matched_observations", observations.Load(), "observation_updates", updates.Load())
			return nil
		case now := <-expiry.C:
			processor.Expire(now)
		case <-ticker.C:
			logger.Info("ingestion status", "clusters", len(registry.Snapshot()), "records_received", records.Load(), "matched_observations", observations.Load(), "observation_updates", updates.Load())
		}
	}
}
