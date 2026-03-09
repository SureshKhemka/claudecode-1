// Package main is the entry point for the sandbox pool service.
//
// Startup sequence:
//  1. Load and validate config (env overrides + defaults).
//  2. Select and construct the infrastructure provider.
//  3. Wrap provider in a circuit-breaker decorator.
//  4. Construct the in-memory sandbox store.
//  5. Construct and start the pool manager (pre-warms the pool).
//  6. Start the HTTP server.
//  7. Block until SIGINT/SIGTERM, then gracefully shut everything down.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sandboxpool/sandboxpool/internal/api"
	"github.com/sandboxpool/sandboxpool/internal/config"
	"github.com/sandboxpool/sandboxpool/internal/domain"
	"github.com/sandboxpool/sandboxpool/internal/infra"
	mockprovider "github.com/sandboxpool/sandboxpool/internal/infra/mock"
	"github.com/sandboxpool/sandboxpool/internal/pool"
	memstore "github.com/sandboxpool/sandboxpool/internal/store/memory"
	"github.com/sandboxpool/sandboxpool/pkg/metrics"
)

func main() {
	// -----------------------------------------------------------------------
	// Logger
	// -----------------------------------------------------------------------
	logLevel := slog.LevelInfo
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(log)

	// -----------------------------------------------------------------------
	// Configuration
	// -----------------------------------------------------------------------
	cfg, err := config.FromEnv(config.Default())
	if err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(1)
	}
	if err := cfg.Validate(); err != nil {
		log.Error("configuration validation failed", "err", err)
		os.Exit(1)
	}

	log.Info("sandbox pool starting",
		"provider", cfg.Infra.Provider,
		"minPoolSize", cfg.Pool.MinSize,
		"maxPoolSize", cfg.Pool.MaxSize,
		"highWaterMark", cfg.Pool.HighWaterMark,
		"leaseTTL", cfg.Pool.LeaseTTL,
	)

	// -----------------------------------------------------------------------
	// Infrastructure provider
	// -----------------------------------------------------------------------
	var rawProvider domain.InfrastructureProvider
	switch cfg.Infra.Provider {
	case "mock", "":
		rawProvider = mockprovider.New(cfg.Infra.Mock)
		log.Info("using mock infrastructure provider",
			"provisionDelay", cfg.Infra.Mock.ProvisionDelay,
			"failureRate", cfg.Infra.Mock.FailureRate,
		)
	// Add "kubernetes" case here when implementing the real provider:
	// case "kubernetes":
	//     rawProvider = k8sprovider.New(cfg.Infra.Kubernetes, log)
	default:
		log.Error("unknown infrastructure provider", "provider", cfg.Infra.Provider)
		os.Exit(1)
	}

	// Wrap with a circuit breaker so infra API failures are isolated.
	protectedProvider := infra.NewProtectedProvider(rawProvider, cfg.CircuitBreaker)
	log.Info("circuit breaker configured",
		"threshold", cfg.CircuitBreaker.Threshold,
		"timeout", cfg.CircuitBreaker.Timeout,
	)

	// -----------------------------------------------------------------------
	// Sandbox store (in-memory for single-node; swap for Redis in multi-replica)
	// -----------------------------------------------------------------------
	store := memstore.New()

	// -----------------------------------------------------------------------
	// Metrics recorder (no-op by default; replace with Prometheus wrapper)
	// -----------------------------------------------------------------------
	var rec metrics.Recorder = metrics.NoopRecorder{}

	// -----------------------------------------------------------------------
	// Pool manager
	// -----------------------------------------------------------------------
	poolManager := pool.New(cfg.Pool, protectedProvider, store, rec, log)

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	if err := poolManager.Start(rootCtx); err != nil {
		log.Error("failed to start pool manager", "err", err)
		os.Exit(1)
	}

	// -----------------------------------------------------------------------
	// HTTP API server
	// -----------------------------------------------------------------------
	server := api.NewServer(cfg.API, poolManager, log)

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Start()
	}()

	// -----------------------------------------------------------------------
	// Wait for shutdown signal or server error
	// -----------------------------------------------------------------------
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Info("received shutdown signal", "signal", sig)
	case err := <-serverErr:
		if err != nil {
			log.Error("HTTP server error", "err", err)
		}
	}

	// Cancel the root context so all background goroutines begin stopping.
	rootCancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := server.Stop(shutdownCtx); err != nil {
		log.Error("HTTP server shutdown error", "err", err)
	}
	if err := poolManager.Stop(shutdownCtx); err != nil {
		log.Error("pool manager shutdown error", "err", err)
	}

	log.Info("sandbox pool service stopped cleanly")
}
