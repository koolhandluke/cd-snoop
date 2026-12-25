package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/diagnostic"
	"cd-snoop/internal/incident"
	"cd-snoop/internal/models"
	"cd-snoop/internal/parsing"
	"cd-snoop/internal/reporter"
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
	metrics := &reporter.Metrics{}
	reports, err := reporter.New(cfg.Reporting, os.Stdout, metrics)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), cfg.Reporting.DeliveryTimeout.Value())
		defer cancel()
		if err := reports.Close(closeCtx); err != nil {
			logger.Warn("report shutdown deadline reached")
		}
	}()

	runner := diagnostic.Runner{Registry: registry, Settings: cfg.Diagnostics}
	scheduler, err := incident.New(cfg.Controller, runner.Investigate, reports.Offer)
	if err != nil {
		return err
	}
	metrics.Stats = scheduler.Stats
	var server *http.Server
	if cfg.Reporting.Prometheus.Enabled {
		listener, err := net.Listen("tcp", cfg.Reporting.Prometheus.ListenAddress)
		if err != nil {
			return fmt.Errorf("cannot listen on metrics address")
		}
		server = &http.Server{Handler: metrics.Handler(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
		go func() {
			if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
				logger.Error("metrics server stopped")
				stop()
			}
		}()
		defer func() {
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server.Shutdown(shutdown)
		}()
	}
	processor := parsing.New(cfg.Parsing, cfg.Rules, func(alias string) (string, bool) { e, ok := registry.Resolve(alias); return e.ID, ok }, func(e models.ParsedEvent) {
		if e.Update {
			metrics.Updates.Add(1)
		} else {
			metrics.Matched.Add(1)
		}
		if _, err := scheduler.Submit(e); err != nil {
			metrics.Rejected.Add(1)
			logger.Warn("incident admission rejected", "reason", err.Error())
		}
	}, func(state string) { logger.Warn(state) })
	manager := watcher.Manager{Registry: registry, Sources: cfg.Sources, Limits: cfg.Watcher, Logger: logger, OnNotice: metrics.Notice, Sink: func(ctx context.Context, r models.LogRecord) error {
		if err := processor.Push(ctx, r); err != nil {
			return err
		}
		metrics.Records.Add(1)
		return nil
	}}
	schedulerCtx, stopScheduler := context.WithCancel(context.Background())
	defer stopScheduler()
	var schedulerWG sync.WaitGroup
	schedulerWG.Add(1)
	go func() { defer schedulerWG.Done(); _ = scheduler.Run(schedulerCtx) }()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); registry.Run(ctx, logger) }()
	go func() { defer wg.Done(); manager.Run(ctx) }()
	logger.Info("incident scheduler and diagnostic runbooks started", "clusters", len(registry.Snapshot()), "sources", len(cfg.Sources), "rules", len(cfg.Rules))
	expiry := time.NewTicker(200 * time.Millisecond)
	defer expiry.Stop()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			processor.Flush()
			stopScheduler()
			schedulerWG.Wait()
			logger.Info("monitor stopped", "records_received", metrics.Records.Load(), "matched_observations", metrics.Matched.Load(), "observation_updates", metrics.Updates.Load(), "observations_rejected", metrics.Rejected.Load(), "incidents_retained", len(scheduler.Snapshot()))
			return nil
		case now := <-expiry.C:
			processor.Expire(now)
			scheduler.Expire(now)
		case <-ticker.C:
			logger.Info("ingestion status", "clusters", len(registry.Snapshot()), "records_received", metrics.Records.Load(), "matched_observations", metrics.Matched.Load(), "observation_updates", metrics.Updates.Load(), "observations_rejected", metrics.Rejected.Load(), "incidents_retained", len(scheduler.Snapshot()))
		}
	}
}
