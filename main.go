package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ppstat/internal/auth"
	"ppstat/internal/config"
	"ppstat/internal/httpapi"
	"ppstat/internal/ingest"
	"ppstat/internal/store"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	cfg, err := config.Load()
	if err != nil {
		log.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	eventStore, err := store.Open(cfg.MySQLDSN)
	if err != nil {
		log.Error("open telemetry database", "error", err)
		os.Exit(1)
	}
	defer eventStore.Close()
	if err := eventStore.EnsureSchema(ctx); err != nil {
		log.Error("ensure telemetry schema", "error", err)
		os.Exit(1)
	}

	source, closeAuthDB, err := credentialSource(cfg, log)
	if err != nil {
		log.Error("configure credentials", "error", err)
		os.Exit(1)
	}
	defer closeAuthDB()

	metrics := &ingest.Metrics{}
	pool := ingest.New(eventStore, cfg.Workers, cfg.QueueSize, cfg.BatchSize, cfg.FlushInterval, metrics, log)
	pool.Start()

	api := httpapi.New(cfg, auth.NewVerifier(source, cfg.CredentialCacheTTL), pool, eventStore.DB(), log)
	server := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		log.Info("ppstat listening", "addr", cfg.ListenAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "error", err)
			stop()
		}
	}()

	retentionDone := make(chan struct{})
	go retentionLoop(ctx, eventStore, cfg.RetentionDays, cfg.RetentionCheckInterval, log, retentionDone)

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	_ = server.Shutdown(shutdownCtx)
	pool.Close(shutdownCtx)
	cancel()
	<-retentionDone
	log.Info("ppstat stopped")
}

func credentialSource(cfg config.Config, log *slog.Logger) (auth.Source, func(), error) {
	if cfg.PPCenterMySQLDSN != "" {
		db, err := sql.Open("mysql", cfg.PPCenterMySQLDSN)
		if err != nil {
			return nil, func() {}, err
		}
		db.SetMaxOpenConns(8)
		db.SetMaxIdleConns(4)
		db.SetConnMaxLifetime(30 * time.Minute)
		if err := db.Ping(); err != nil {
			db.Close()
			return nil, func() {}, err
		}
		log.Info("credential source: ppcenter mysql")
		return auth.NewMySQLSource(db), func() { _ = db.Close() }, nil
	}
	log.Warn("credential source: static app (development only)")
	return auth.StaticSource{
		AppID:  cfg.StaticAppID,
		Secret: cfg.StaticAppSecret,
	}, func() {}, nil
}

func retentionLoop(ctx context.Context, s *store.Store, days int, interval time.Duration, log *slog.Logger, done chan<- struct{}) {
	defer close(done)
	if days <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour)
			pruneCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			n, err := s.DeleteOlderThan(pruneCtx, cutoff)
			cancel()
			if err != nil {
				log.Warn("telemetry retention failed", "error", err)
				continue
			}
			if n > 0 {
				log.Info("telemetry retention pruned", "events", n, "cutoff", cutoff)
			}
		}
	}
}
