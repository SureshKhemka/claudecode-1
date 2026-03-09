package api

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/sandboxpool/sandboxpool/internal/config"
	"github.com/sandboxpool/sandboxpool/internal/domain"
)

// Server wraps the HTTP server and its router.
type Server struct {
	httpServer *http.Server
	log        *slog.Logger
}

// NewServer constructs an HTTP server with all routes registered.
func NewServer(
	cfg config.APIConfig,
	pool domain.PoolManager,
	log *slog.Logger,
) *Server {
	h := NewHandler(pool, log)
	mux := http.NewServeMux()

	// ---- Public routes ----
	// POST /v1/sandboxes/acquire
	mux.HandleFunc("POST /v1/sandboxes/acquire", h.AcquireSandbox)

	// DELETE /v1/sandboxes/{token}/release  (Go 1.22 path params)
	mux.HandleFunc("DELETE /v1/sandboxes/{token}/release", h.ReleaseSandbox)

	// PUT /v1/sandboxes/{token}/renew
	mux.HandleFunc("PUT /v1/sandboxes/{token}/renew", h.RenewLease)

	// ---- Admin routes (optionally auth-protected) ----
	adminMux := http.NewServeMux()
	adminMux.HandleFunc("GET /v1/pool/stats", h.GetPoolStats)

	mux.Handle("/v1/pool/", chain(adminMux,
		adminAuthMiddleware(cfg.AdminToken),
	))

	// ---- Health endpoint ----
	mux.HandleFunc("GET /healthz", h.Healthz)

	// Build middleware stack (outermost first).
	handler := chain(mux,
		recoveryMiddleware(log),
		requestIDMiddleware,
		loggingMiddleware(log),
	)

	httpServer := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      handler,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		IdleTimeout:  cfg.IdleTimeout,
	}

	return &Server{httpServer: httpServer, log: log}
}

// Start begins listening and serving. It blocks until the server shuts down.
// Call Stop to initiate a graceful shutdown.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.httpServer.Addr, err)
	}
	s.log.Info("HTTP server listening", "addr", ln.Addr())
	if err := s.httpServer.Serve(ln); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// Stop performs a graceful shutdown, waiting up to the supplied context's
// deadline for in-flight requests to complete.
func (s *Server) Stop(ctx context.Context) error {
	s.log.Info("HTTP server shutting down")
	shutdownCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(shutdownCtx)
}
